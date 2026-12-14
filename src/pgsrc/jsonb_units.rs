//! The live proof of the PostgreSQL jsonb and text unit keys (PR S4e).
//! [`crate::dialect::Scoping::POSTGRES`] answers `jsonb_units`, and that answer is a claim about
//! what a real PostgreSQL server does with the shapes `crate::target::postgres`'s `filter_bind`
//! renders for a unit filter (the one its MV reads and writes run, `Param`eters and all): every key
//! goes over the wire as an **untyped** text parameter (the
//! target plan §0.3 — `unit_filter` binds a key by position, no `CAST(? AS JSON)` there)
//! and the server types it as `jsonb` in the comparison position. The legs measure exactly that on
//! the majors the source floor keeps: `(doc) = $1` and the multi-unit `(grp, doc) IN (($1,$2),…)`
//! — the two shapes MySQL-family targets refuse a jsonb unit for (MySQL's `IN` list compares JSON
//! by representation, MariaDB's filter compares as text) — match a byte-different but jsonb-equal
//! document and refuse a differing one. Beside them: `doc -> 'a'` is `jsonb` and `doc ->> 'a'` is
//! unquoted `text` (the byte equality that makes the text arrow a plain unit on every family), and
//! a `jsonb_*` function result compares by value like the column — the arm the MariaDB asymmetry
//! refuses on the MySQL family. The fourth leg measures the limit of that claim, because a unit key
//! is exactly where it bites: `jsonb` equality compares numbers numerically, so `{"a": 1}`,
//! `{"a": 1.0}` and `{"a": 1.00}` are one value with three printed texts, and the MV's key is the
//! printed text (the target's read asks every column as `<col>::text`). It measures the round trip —
//! the value's one unit, the MV's `jsonb` key index refusing a second spelling `23505`, the
//! delete-by-the-other-spelling hitting exactly its one row, and a spelling-only `UPDATE` that
//! changes the text while the filter matches the same ids — so the flag's claim is stated with its
//! boundary: the **comparison** is by value, the **printing** is not canonical (the non-faithful
//! type of the determinism classifier's R12, whose decision is the owner's `D1` and not this PR's).
//!
//! Parameters are bound as the target's dispatcher binds them: [`crate::target::postgres`]'s
//! `Param` sends a key's text in **text format** for whatever type the server infers for the
//! position (`accepts` is any type, so the server's own input function runs on the bytes — T2), and
//! the legs bind through the same `ToSql` shape (`Untyped` below, a copy of that module-private
//! type). A `jsonb` column therefore gets a `jsonb`-typed parameter it compares by value, with no
//! `CAST(? AS JSON)` anywhere: each leg proves the wire shape the engine uses and not only the
//! statement text. Every read goes through `try_get` into
//! an owned `Option<String>` (the no-panic rule: a wrong column type is an error line, never a
//! panic), every selected column is cast `::text` at the call site, and `pg_catalog` is read only
//! through qualified names — including the fixture's own column type, so a leg proves it measured
//! `jsonb` and not `text` or `json`.
//!
//! Gated on the servers the CI `integration-pgsrc` job starts (pg17/pg18/pg19, the source floor);
//! `LAZYVIEW_TEST_REQUIRE_PG=1` turns a missing server into a failure ([`crate::livetest::servers`]).

use std::error::Error;

use anyhow::Context;
use tokio_postgres::types::{private::BytesMut, Format, IsNull, ToSql, Type};

use crate::livetest::{servers, Db};

/// One parameter of a leg, in the shape [`crate::target::postgres`]'s module-private `Param` gives a
/// unit key: the text as the writer stored it, sent in **text format** for whatever type the server
/// infers for the position (`accepts` is any type, so the server's own input function runs on the
/// bytes — the target plan's T2). That is what makes a `jsonb` key a `jsonb` comparison to the
/// server, with no `CAST(? AS JSON)` in sight. `None` is a SQL NULL.
#[derive(Debug)]
struct Untyped(Option<String>);

impl ToSql for Untyped {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn Error + Sync + Send>> {
        match &self.0 {
            None => Ok(IsNull::Yes),
            Some(s) => {
                out.extend_from_slice(s.as_bytes());
                Ok(IsNull::No)
            }
        }
    }

    /// Any type: the text is the server's own input form for whatever it infers here.
    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn to_sql_checked(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn Error + Sync + Send>> {
        self.to_sql(ty, out)
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        Format::Text
    }
}

/// A bound key: the text a unit value is stored as, untyped, as `unit_filter` hands it to its
/// dispatcher.
fn bind(text: &str) -> Untyped {
    Untyped(Some(text.to_string()))
}

/// A NULL unit value, as the filter's `IS NULL` arm never sends it and `= $n` must not match on it.
fn null() -> Untyped {
    Untyped(None)
}

/// Runs `sql` with `params` bound as the unit filter binds them, and returns the rows as text
/// (`col::text` at every call site, `try_get` into `Option<String>`, so a wrong column shape is an
/// error line and not a panic — the shape [`Db::rows`] gives, with parameters beside it).
async fn filter(db: &Db, sql: &str, params: &[Untyped]) -> Vec<Vec<Option<String>>> {
    let bound: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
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

/// A write statement in the shape the target's write path runs it (`exec` of
/// `crate::target::postgres`: its `Param`-shaped untyped parameters, `execute` rather than
/// `query`). `Ok(n)` is the server's row count; `Err(code)` is the SQLSTATE it answered, which is
/// what a leg that proves a refusal asserts (the `group_scope` legs' shape).
async fn write(db: &Db, sql: &str, params: &[Untyped]) -> std::result::Result<u64, String> {
    let bound: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    db.client.execute(sql, &bound).await.map_err(|e| {
        e.code()
            .map(|c| c.code().to_string())
            .unwrap_or_else(|| e.to_string())
    })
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
            &[null()],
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
            &format!("SELECT id::text FROM {t} WHERE (jsonb_extract_path(doc, 'meta')) = $1"),
            &[bind("{\"m\": 2,\"k\":1}")],
        )
        .await;
        let built_by_value = filter(
            &db,
            // `1::text`, not `1`: `filter` reads every column as text with `try_get`, which is the
            // shape `Db::rows` gives and what the target's own read does (`<col>::text`), and a bare
            // `1` is int4 — a column the leg would fail to deserialize rather than fail to compare.
            "SELECT 1::text AS one WHERE (jsonb_build_object('k', 1, 'm', 2)) = $1",
            &[bind("{ \"m\" : 2 , \"k\" : 1 }")],
        )
        .await;
        let path_absent = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (jsonb_extract_path(doc, 'meta')) = $1"),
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

/// The one thing the flag's "compares by value" does **not** promise, measured because it is exactly
/// what a unit key lives on: `jsonb` compares numbers numerically, so `{"a": 1}`, `{"a": 1.0}` and
/// `{"a": 1.00}` are one value that **prints** three ways (`jsonb` keeps a number's scale, so its
/// output function is not injective on its own equality classes — the determinism advisor's
/// non-faithful type, R12/P3j). The unit filter is on the value's side, one bound key matches all
/// three, and so is the server's own `GROUP BY`. The MV's key, though, is the **printed** text: the
/// target's read asks for every column `<col>::text` (`crate::target::postgres`) and `crate::mv`
/// keeps those bytes as the unit ([`crate::datum::Datum::from_pg_text`] stores jsonb as the text the
/// server printed). This leg runs that round trip against the server, in the statements the write
/// path issues, and states what it costs:
///
/// * the view's own grouping is the oracle, as a bag under `jsonb` equality: three spellings of
///   `{"a": 1}` and two of `{"n": …}` are **two** units, with counts 3 and 2 — never five;
/// * the MV cannot hold two spellings of one unit: its `PRIMARY KEY (grp, doc)` is a `jsonb` index,
///   so a second spelling of a stored value is refused `23505 unique_violation` (a refresh that
///   inserted the new spelling before deleting the old fails loudly, not quietly);
/// * the cycle is still exact: the DELETE of a unit asked with the **other** spelling is the delete
///   of that unit (1 row), and re-inserting it from the aggregate gives one row again — two units,
///   counts 3 and 2, nothing lost or duplicated;
/// * and here the two readings part: a spelling-only `UPDATE` leaves the row the same value
///   (`(doc) = $1` matches the same ids before and after) while `doc::text` changed — so a diff that
///   compares the key as the text the read gives, which is how the MV compares it, sees a change the
///   server says there is none. A `jsonb` unit key therefore converges (no unit is lost or
///   duplicated) but is not printed-canonical, so an equal-but-reformatted document can produce a
///   downstream change that carries no new value. Deciding what to do about that — canonicalize the
///   printed representative, or classify the view as non-deterministic — is the classifier's rule
///   (R12) and the owner's `D1`, not this PR's; what S4e needs from it is only the half the flag
///   claims: **the comparison** is by value, and that half the legs above measure.
#[tokio::test]
async fn a_spelling_only_change_keeps_one_jsonb_unit() {
    let name = "pgsrc::jsonb_units::a_spelling_only_change_keeps_one_jsonb_unit";
    let Some(servers) = servers(name) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "jbv_faith").await.unwrap();
        db.exec(&[
            &format!(
                "CREATE TABLE {}.docs (id integer PRIMARY KEY, grp integer, doc jsonb)",
                db.schema
            ),
            &format!(
                "INSERT INTO {}.docs VALUES \
                 (1, 7, '{{\"a\": 1}}'), (2, 7, '{{\"a\": 1.0}}'), (3, 7, '{{\"a\": 1.00}}'), \
                 (4, 7, '{{\"n\": {{\"v\": 1}}}}'), (5, 7, '{{\"n\": {{\"v\": 1.0}}}}')",
                db.schema
            ),
            // The MV as `crate::mv` lays it out: the unit columns, and their key.
            &format!(
                "CREATE TABLE {}.mv_unit (grp integer, doc jsonb, n integer, PRIMARY KEY (grp, doc))",
                db.schema
            ),
            // The sibling type the catalog loader also calls "json": `json` (no equality operator).
            &format!("CREATE TABLE {}.js (id integer PRIMARY KEY, j json)", db.schema),
            &format!("INSERT INTO {}.js VALUES (1, '{{\"a\": 1}}')", db.schema),
        ])
        .await
        .unwrap();
        let t = format!("{}.docs", db.schema);
        let m = format!("{}.mv_unit", db.schema);
        let js = format!("{}.js", db.schema);
        // Both JSON types, from pg_catalog: the loader maps them to the ONE neutral data_type
        // "json" (`crate::pgsrc::catalog`), which is why the plan cannot tell them apart and why
        // this leg reads the types back — the flag's claim is `jsonb`'s, and the next read pair is
        // the proof that the other one is not comparable at all.
        let types = db
            .rows(&format!(
                "SELECT 'doc'::text, a.atttypid::regtype::text FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = '{t}'::regclass AND a.attname = 'doc' \
                 UNION ALL \
                 SELECT 'j', b.atttypid::regtype::text FROM pg_catalog.pg_attribute b \
                 WHERE b.attrelid = '{js}'::regclass AND b.attname = 'j' ORDER BY 1"
            ))
            .await
            .unwrap();
        // The five rows are two values…
        let units = db
            .rows(&format!(
                "SELECT count(*)::text FROM (SELECT doc FROM {t} WHERE grp = 7 GROUP BY doc) u"
            ))
            .await
            .unwrap();
        // …with the counts the oracle gives, sorted so the line is one comparable value.
        let counts = db
            .rows(&format!(
                "SELECT string_agg(c, ',' ORDER BY c) FROM \
                 (SELECT count(*)::text AS c FROM {t} WHERE grp = 7 GROUP BY doc) u"
            ))
            .await
            .unwrap();
        // …but five printed texts: `jsonb`'s output keeps a number's scale, so its printing is not
        // injective on its equality classes (this is the whole non-faithfulness, in one read).
        let spellings = db
            .rows(&format!(
                "SELECT DISTINCT doc::text FROM {t} WHERE grp = 7 ORDER BY doc::text"
            ))
            .await
            .unwrap();
        // One bound key, untyped, finds every byte-different row of the unit - the filter's side of
        // the story, with numeric scale instead of key order.
        let a_family = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (grp, doc) IN (($1,$2)) ORDER BY id"),
            &[bind("7"), bind("{\"a\":1}")],
        )
        .await;
        let n_family = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (grp, doc) IN (($1,$2)) ORDER BY id"),
            &[bind("7"), bind("{\"n\": {\"v\": 1.0}}")],
        )
        .await;
        // The MV filled the way the refresh fills it: the aggregate keyed by the unit.
        db.exec(&[&format!(
            "INSERT INTO {m} SELECT grp, doc, count(*)::integer FROM {t} WHERE grp = 7 GROUP BY \
             grp, doc"
        )])
        .await
        .unwrap();
        let mv_units = db
            .rows(&format!("SELECT count(*)::text FROM {m}"))
            .await
            .unwrap();
        let mv_total = db
            .rows(&format!("SELECT sum(n)::text FROM {m}"))
            .await
            .unwrap();
        // A second spelling of a stored unit cannot be added: the MV's key index is a `jsonb` one,
        // so it compares by value - two rows for one value are one key violation.
        let dup = write(
            &db,
            &format!("INSERT INTO {m} VALUES (7, $1, 1)"),
            &[bind("{\"a\": 1.00}")],
        )
        .await;
        // A value that really differs is a second unit, and its delete asked with the *other*
        // spelling of itself still finds it (1 row): the write direction compares by value too.
        let fresh = write(
            &db,
            &format!("INSERT INTO {m} VALUES (7, $1, 1)"),
            &[bind("{\"a\": 1.5}")],
        )
        .await;
        let mv_three = db
            .rows(&format!("SELECT count(*)::text FROM {m}"))
            .await
            .unwrap();
        let gone = write(
            &db,
            &format!("DELETE FROM {m} WHERE (grp, doc) IN (($1,$2))"),
            &[bind("7"), bind("{\"a\": 1.50}")],
        )
        .await;
        // The spelling-only cycle, in the two statements a refresh issues for a unit: the DELETE of
        // the old key, then the aggregate's row for it.
        let deleted = write(
            &db,
            &format!("DELETE FROM {m} WHERE (grp, doc) IN (($1,$2))"),
            &[bind("7"), bind("{\"a\": 1.0}")],
        )
        .await;
        let reinserted = write(
            &db,
            &format!(
                "INSERT INTO {m} SELECT grp, doc, count(*)::integer FROM {t} WHERE grp = 7 AND \
                 (doc) = $1 GROUP BY grp, doc"
            ),
            &[bind("{\"a\": 1.000}")],
        )
        .await;
        let mv_after_cycle = db
            .rows(&format!("SELECT count(*)::text FROM {m}"))
            .await
            .unwrap();
        let total_after_cycle = db
            .rows(&format!("SELECT sum(n)::text FROM {m}"))
            .await
            .unwrap();
        // The bag equality both directions, as the server judges it: every unit of the view exists
        // in the MV under `jsonb` equality and every MV row has its source unit.
        let missing = db
            .rows(&format!(
                "SELECT count(*)::text FROM (SELECT DISTINCT grp, doc FROM {t} WHERE grp = 7) v \
                 WHERE NOT EXISTS (SELECT 1 FROM {m} w WHERE w.grp = v.grp AND w.doc = v.doc)"
            ))
            .await
            .unwrap();
        let surplus = db
            .rows(&format!(
                "SELECT count(*)::text FROM {m} w WHERE NOT EXISTS \
                 (SELECT 1 FROM {t} v WHERE v.grp = w.grp AND v.doc = w.doc AND v.grp = 7)"
            ))
            .await
            .unwrap();
        // And the case the two readings disagree on: the same value, printed differently. The row
        // stays the one value the filter matches, and its text is what changed.
        let text_before = db
            .rows(&format!("SELECT doc::text FROM {t} WHERE id = 1"))
            .await
            .unwrap();
        let matched_before = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (grp, doc) IN (($1,$2)) ORDER BY id"),
            &[bind("7"), bind("{\"a\": 1}")],
        )
        .await;
        db.exec(&[&format!(
            "UPDATE {t} SET doc = '{{\"a\": 1.000}}' WHERE id = 1"
        )])
        .await
        .unwrap();
        let text_after = db
            .rows(&format!("SELECT doc::text FROM {t} WHERE id = 1"))
            .await
            .unwrap();
        let matched_after = filter(
            &db,
            &format!("SELECT id::text FROM {t} WHERE (grp, doc) IN (($1,$2)) ORDER BY id"),
            &[bind("7"), bind("{\"a\": 1}")],
        )
        .await;
        // `json`, the type the catalog loader also calls "json", cannot even be grouped: no equality
        // operator. The plan's "json" data_type cannot see this difference (see the module doc).
        let json_group_by = {
            match db
                .client
                .query(&format!("SELECT j FROM {js} GROUP BY j"), &[])
                .await
            {
                Ok(_) => None,
                Err(e) => e.code().map(|c| c.code().to_string()),
            }
        };
        db.cleanup().await;
        assert_eq!(
            types,
            vec![
                vec![Some("doc".into()), Some("jsonb".into())],
                vec![Some("j".into()), Some("json".into())],
            ],
            "{}: the fixture is jsonb beside a json column",
            server.flavor
        );
        assert_eq!(
            units,
            vec![vec![Some("2".into())]],
            "{}: five rows, two `jsonb` values: the group is the equality class, not the text",
            server.flavor
        );
        assert_eq!(
            counts,
            vec![vec![Some("2,3".into())]],
            "{}: the oracle's bags (2 and 3 rows) under jsonb equality",
            server.flavor
        );
        assert_eq!(
            spellings,
            vec![
                vec![Some(r#"{"a": 1}"#.into())],
                vec![Some(r#"{"a": 1.0}"#.into())],
                vec![Some(r#"{"a": 1.00}"#.into())],
                vec![Some(r#"{"n": {"v": 1}}"#.into())],
                vec![Some(r#"{"n": {"v": 1.0}}"#.into())],
            ],
            "{}: five printed texts for two values - jsonb's printing is not injective on its \
             own equality classes, so the text the MV keeps is not a canonical name of the value",
            server.flavor
        );
        assert_eq!(
            a_family,
            vec![
                vec![Some("1".into())],
                vec![Some("2".into())],
                vec![Some("3".into())]
            ],
            "{}: one untyped key matches all three spellings (the filter compares by value)",
            server.flavor
        );
        assert_eq!(
            n_family,
            vec![vec![Some("4".into())], vec![Some("5".into())]],
            "{}: and inside a nested document, where the scale is one level down",
            server.flavor
        );
        assert_eq!(
            mv_units,
            vec![vec![Some("2".into())]],
            "{}: the refresh writes one MV row per value",
            server.flavor
        );
        assert_eq!(
            mv_total,
            vec![vec![Some("5".into())]],
            "{}: every source row is in some unit",
            server.flavor
        );
        assert_eq!(
            dup,
            Err("23505".to_string()),
            "{}: a second spelling of a stored unit is refused by the MV's own key - the MV \
             cannot hold two rows for one value, so a refresh that inserted before deleting fails \
             loudly rather than duplicating",
            server.flavor
        );
        assert_eq!(
            fresh,
            Ok(1),
            "{}: a different value is a second unit",
            server.flavor
        );
        assert_eq!(
            mv_three,
            vec![vec![Some("3".into())]],
            "{}: and it is there",
            server.flavor
        );
        assert_eq!(
            gone,
            Ok(1),
            "{}: deleted by the other spelling of the same value",
            server.flavor
        );
        assert_eq!(
            deleted,
            Ok(1),
            "{}: the refresh's DELETE, asked with the other spelling of the unit, is exactly its \
             one row",
            server.flavor
        );
        assert_eq!(
            reinserted,
            Ok(1),
            "{}: and its INSERT puts the unit back, in the spelling the aggregate printed",
            server.flavor
        );
        assert_eq!(
            mv_after_cycle,
            vec![vec![Some("2".into())]],
            "{}: no unit lost or duplicated by a spelling-only cycle",
            server.flavor
        );
        assert_eq!(
            total_after_cycle,
            vec![vec![Some("5".into())]],
            "{}: and no row counted twice",
            server.flavor
        );
        assert_eq!(
            missing,
            vec![vec![Some("0".into())]],
            "{}: every unit of the view is in the MV (jsonb equality)",
            server.flavor
        );
        assert_eq!(
            surplus,
            vec![vec![Some("0".into())]],
            "{}: and every MV row has its unit in the view",
            server.flavor
        );
        assert_ne!(
            text_before, text_after,
            "{}: a spelling-only UPDATE changes the printed text the MV reads as the key \
             ({text_before:?} -> {text_after:?})",
            server.flavor
        );
        assert_eq!(
            matched_before, matched_after,
            "{}: while the value and the rows the filter matches are unchanged - so a text-level \
             comparison of the key (which is how the MV reads it, every column `<col>::text`) sees \
             a change the server says there is none: an equal-but-reformatted document is a \
             downstream change with no new value. The classifier's R12 and the owner's D1 decide \
             what lazyview does about that; S4e's flag claims the comparison only, and the legs \
             above measure it.",
            server.flavor
        );
        assert_eq!(
            json_group_by.as_deref(),
            Some("42883"),
            "{}: grouping a `json` column (the other type the loader calls \"json\") is the \
             server's own error - `json` has no equality operator, so the flag's claim is `jsonb`'s \
             and the neutral data_type cannot tell the two apart",
            server.flavor
        );
    }
}
