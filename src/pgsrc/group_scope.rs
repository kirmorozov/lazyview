//! The live proof of the PostgreSQL `GROUP BY` scoping rules and of the two construct refusals
//! (PR S4d). `crate::dialect::Scoping::POSTGRES` carries the claims — an output alias resolves in
//! `GROUP BY` and not in `HAVING`, a grouped **primary key** determines the rest of that row, `LATERAL`
//! and `DISTINCT ON` exist on the server and lazyview does not accept them — and every one of them is a
//! claim about what a real PostgreSQL server does. `crate::dialect` names std, `sqlparser` and
//! `anyhow` only, so it may not reach `crate::livetest`, and the legs that check those claims
//! live here, in the `pgsrc` host tests,
//! exactly like the vocabulary legs of [`crate::pgsrc::fn_vocab`] and `catalog`'s own `mod live`.
//!
//! Each leg runs the statement on the server and asserts the answer, with the `try_get`/
//! `Option<String>` shape [`crate::livetest::Db::rows`] gives (a wrong column type is an error line,
//! never a panic), and reads `pg_catalog` only through qualified names. The refusals are asserted as
//! the server's own, by `SQLSTATE`: `42803` (`not_in_sql_standard_group_by_clause`) for a select list
//! the grouped columns do not determine and `42703` (`undefined_column`) for a name that is neither a
//! column nor an output alias. So the shape this file proves is the one the analyzer is allowed to
//! assume: what is planned matches what the server answers, and where the server refuses, lazyview
//! refuses too — `LATERAL` and `DISTINCT ON` included, which the last leg shows running here while
//! `Scoping` keeps them off (the refusal is lazyview's v1 rule, not the server's).
//!
//! The catalog side of the second claim — that `TableInfo::pk` is the server's real primary key, the
//! one column set the rule may trust — is proven by `crate::pgsrc::catalog`'s `mod live`, which reads
//! the key from `pg_catalog` (and drops a nullable `UNIQUE`, an expression `UNIQUE INDEX` and a
//! constraint-less index from `unique_keys`). What these legs add is the other half of the same
//! boundary: that the server's `GROUP BY` rule reaches **no further** than the primary key, so the
//! analyzer must not trust the rest of what the catalog knows.
//!
//! Gated on the servers the CI `integration-pgsrc` job starts (pg17/pg18/pg19, the source floor);
//! `LAZYVIEW_TEST_REQUIRE_PG=1` turns a missing server into a failure ([`crate::livetest::servers`]).

use crate::livetest::{servers, Db};

/// The SQLSTATE the server answered `sql` with, or `None` when it ran. The legs that prove a refusal
/// are the analyzer's conservative half: a plan may only assume what the server accepts.
async fn answered(db: &Db, sql: &str) -> Option<String> {
    match db.client.query(sql, &[]).await {
        Ok(_) => None,
        Err(e) => e.code().map(|c| c.code().to_string()),
    }
}

/// `sql` ran and returned `want` rows (the text columns, as `Db::rows` reads them: every column of
/// the statement is cast `::text` at the call site, so a wrong shape is an error line, not a panic).
async fn runs(db: &Db, sql: &str, want: usize) -> Vec<Vec<Option<String>>> {
    let rows = db
        .rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    assert_eq!(rows.len(), want, "{sql}");
    rows
}

/// The tables the legs group over: `orders` (one primary key, ordinary non-key columns), `items` (a
/// two-column primary key, so a join to it holds several rows per order) and `tags` (two `UNIQUE`
/// constraints beside its primary key, one over a `NOT NULL` column and one over a nullable column —
/// the shapes the server refuses to see as determinants, and the shapes the loader tells apart).
async fn fixture(db: &Db) {
    db.exec(&[
        &format!(
            "CREATE TABLE {}.orders (id integer PRIMARY KEY, customer_id integer, \
             status character varying(16) NOT NULL, total numeric, note text)",
            db.schema
        ),
        &format!(
            "INSERT INTO {}.orders VALUES \
             (1, 10, 'new', 10.5, 'a'), (2, 10, 'new', 20.0, 'b'), (3, 20, 'paid', 5.0, 'c')",
            db.schema
        ),
        &format!(
            "CREATE TABLE {}.items (order_id integer, line integer, qty integer, \
             PRIMARY KEY (order_id, line))",
            db.schema
        ),
        &format!(
            "INSERT INTO {}.items VALUES (1, 1, 2), (1, 2, 3), (2, 1, 1)",
            db.schema
        ),
        &format!(
            "CREATE TABLE {}.tags (id integer PRIMARY KEY, slug integer NOT NULL, owner integer, \
             tag character varying(16), UNIQUE (slug), UNIQUE (owner))",
            db.schema
        ),
        &format!(
            "INSERT INTO {}.tags VALUES (1, 100, 7, 'a'), (2, 200, 8, 'b'), (3, 300, NULL, 'c')",
            db.schema
        ),
    ])
    .await
    .unwrap();
}

/// `Scoping::group_by_output_alias` and `Scoping::having_output_alias`, on the same statement: in
/// `GROUP BY` an output alias resolves to the expression it names and gives the same rows as that
/// expression written out — the PostgreSQL family's answer is the MySQL family's, so a view the
/// analyzer accepts on one family may not be refused on the other — while in `HAVING` the alias is
/// `42703` on this server. A name that is neither a column nor an alias is that same error in
/// `GROUP BY`, which is what a family without the extension is left with.
#[tokio::test]
async fn output_aliases_resolve_in_group_by_and_not_in_having() {
    let name = "pgsrc::group_scope::output_aliases_resolve_in_group_by_and_not_in_having";
    let Some(servers) = servers(name) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "gsp_alias").await.unwrap();
        fixture(&db).await;
        let o = format!("{}.orders", db.schema);
        // The alias in GROUP BY, and the alias in HAVING, each beside the expression it stands for.
        let by_expr = runs(
            &db,
            &format!("SELECT status, COUNT(*)::text AS n FROM {o} GROUP BY status ORDER BY status"),
            2,
        )
        .await;
        let by_alias = runs(
            &db,
            &format!("SELECT status AS g, COUNT(*)::text AS n FROM {o} GROUP BY g ORDER BY g"),
            2,
        )
        .await;
        assert_eq!(
            by_alias, by_expr,
            "{}: GROUP BY of an output alias must group by the expression it names",
            server.flavor
        );
        // `HAVING` is the clause the two families differ on, and the leg measures the difference: the
        // same statement, with the alias in `HAVING` where the filter was written as the expression, is
        // `42703` on this server while its `GROUP BY <alias>` half resolves. `Scoping::
        // having_output_alias` carries exactly that answer.
        let having_by_expr = runs(
            &db,
            &format!(
                "SELECT status AS g, MAX(note) AS m FROM {o} GROUP BY status \
                 HAVING MAX(note) > 'b' ORDER BY status"
            ),
            1,
        )
        .await;
        let having_by_alias = answered(
            &db,
            &format!(
                "SELECT status AS g, MAX(note) AS m FROM {o} GROUP BY status \
                 HAVING m > 'b' ORDER BY status"
            ),
        )
        .await;
        assert_eq!(
            having_by_expr[0][0].as_deref(),
            Some("paid"),
            "{}: the expression form filters to the group whose highest note is above 'b'",
            server.flavor
        );
        // An alias of an expression, not of a column: the server substitutes the expression.
        let t = runs(
            &db,
            &format!(
                "SELECT (customer_id * 2)::text AS twice, COUNT(*)::text AS n FROM {o} \
                 GROUP BY twice ORDER BY twice"
            ),
            2,
        )
        .await;
        assert_eq!(
            t.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
            vec![Some("20".to_string()), Some("40".to_string())],
            "{}: GROUP BY of an aliased expression",
            server.flavor
        );
        // A name that is both an output alias and a column of the FROM items is the column: the alias
        // here is an aggregate, which `GROUP BY` may not name at all, and the statement runs — so the
        // server read the name as its own column (`status`: two groups, two and one rows). The
        // analyzer's resolver is asked before its output list for exactly this reason.
        let shadow = runs(
            &db,
            &format!(
                "SELECT MAX(note) AS status, COUNT(*)::text AS n FROM {o} \
                 GROUP BY status ORDER BY status"
            ),
            2,
        )
        .await;
        assert_eq!(
            shadow.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            vec![Some("2".to_string()), Some("1".to_string())],
            "{}: `status` in GROUP BY is the column, not the alias of `MAX(note)`",
            server.flavor
        );
        // And a name that is neither is the server's own error, not a grouping.
        let unknown = answered(&db, &format!("SELECT COUNT(*) FROM {o} GROUP BY zz")).await;
        db.cleanup().await;
        assert_eq!(
            unknown.as_deref(),
            Some("42703"),
            "{}: an unknown name in GROUP BY is undefined_column",
            server.flavor
        );
        assert_eq!(
            having_by_alias.as_deref(),
            Some("42703"),
            "{}: HAVING does not resolve an output alias on this family (undefined_column)",
            server.flavor
        );
    }
}

/// `Scoping::functional_dependency_on_pk`: grouping by the whole **primary key** of the grouped table
/// — single or composite — lets the select list and `HAVING` name that table's other columns; anything
/// else the catalog might look like a key does not, and the server says so with `42803`. This is the
/// asymmetry the analyzer plans with (the merge `crate::analyzer::normalize::pull_up` refuses for the
/// MySQL family), so both directions are proven beside each other, and the narrowness of the server's
/// rule with them: PostgreSQL recognizes the dependency only through the primary key, so a `UNIQUE`
/// over a `NOT NULL` column, a nullable `UNIQUE`, half a composite key or another table's key in a join
/// are all refused — which is why `determined_outputs` reads `TableInfo::pk` and not `unique_keys`.
#[tokio::test]
async fn a_grouped_primary_key_determines_the_row_and_a_key_beside_it_does_not() {
    let name =
        "pgsrc::group_scope::a_grouped_primary_key_determines_the_row_and_a_key_beside_it_does_not";
    let Some(servers) = servers(name) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "gsp_dep").await.unwrap();
        fixture(&db).await;
        let o = format!("{}.orders", db.schema);
        let g = format!("{}.tags", db.schema);
        // The primary key, single and composite: the rest of that table's columns are readable.
        let pk = runs(
            &db,
            &format!(
                "SELECT id::text, status, note, COUNT(*)::text AS n FROM {o} GROUP BY id ORDER BY id"
            ),
            3,
        )
        .await;
        assert_eq!(
            pk[0][1].as_deref(),
            Some("new"),
            "{}: by primary key",
            server.flavor
        );
        let composite = runs(
            &db,
            &format!(
                "SELECT order_id::text, line::text, qty::text, COUNT(*)::text AS n FROM {}.items \
                 GROUP BY order_id, line ORDER BY order_id, line",
                db.schema
            ),
            3,
        )
        .await;
        assert_eq!(
            composite[0][2].as_deref(),
            Some("2"),
            "{}: by a composite primary key",
            server.flavor
        );
        // The key-determined column is readable in HAVING too.
        runs(
            &db,
            &format!("SELECT id::text FROM {o} GROUP BY id HAVING MAX(note) < 'b' ORDER BY id"),
            1,
        )
        .await;
        // A `UNIQUE` over a NOT NULL column: a real key, and not the server's determinant.
        let unique_not_null = answered(
            &db,
            &format!("SELECT slug::text, tag FROM {g} GROUP BY slug"),
        )
        .await;
        // A `UNIQUE` over a nullable column: all its NULL rows fall into one group, which is why the
        // loader keeps such an index out of `TableInfo::unique_keys` as well.
        let nullable = answered(
            &db,
            &format!("SELECT owner::text, tag FROM {g} GROUP BY owner"),
        )
        .await;
        // A plain non-key column: the refusal the MySQL family's answer assumes on every grouping.
        let non_key = answered(
            &db,
            &format!("SELECT status, customer_id, COUNT(*)::text AS n FROM {o} GROUP BY status"),
        )
        .await;
        // One column of a composite key is not the key.
        let half_key = answered(
            &db,
            &format!(
                "SELECT order_id::text, qty::text FROM {}.items GROUP BY order_id",
                db.schema
            ),
        )
        .await;
        // Grouping by another table's key would not determine this row either (the legs beside the
        // analyzer's `a_key_determines_its_own_items_columns_and_no_ones_else`): one table per group
        // here, several joined rows there.
        let joined = answered(
            &db,
            &format!(
                "SELECT o.id::text, i.qty::text FROM {o} o JOIN {}.items i ON i.order_id = o.id GROUP BY o.id",
                db.schema
            ),
        )
        .await;
        // The two refused `UNIQUE`s are real, live, unique indexes on this server — `pg_catalog` says
        // so, with the primary key beside them as the only `indisprimary` row — so their refusal above
        // is the planner's documented narrowness, not a constraint the server does not have. (This is
        // also what `crate::pgsrc::catalog` reads to fill `TableInfo`.)
        let keys = runs(
            &db,
            &format!(
                "SELECT c.conname::text, c.contype::text, i.indisunique::text, i.indisprimary::text \
                 FROM pg_catalog.pg_constraint c \
                 JOIN pg_catalog.pg_class cl ON cl.oid = c.conrelid \
                 JOIN pg_catalog.pg_namespace ns ON ns.oid = cl.relnamespace \
                 JOIN pg_catalog.pg_index i ON i.indexrelid = c.conindid \
                 WHERE ns.nspname = '{}' AND cl.relname = 'tags' \
                   AND c.contype IN ('p', 'u') ORDER BY c.conname",
                db.schema
            ),
            3,
        )
        .await;
        db.cleanup().await;
        assert_eq!(
            keys.iter()
                .map(|r| [r[0].clone(), r[1].clone(), r[2].clone(), r[3].clone()])
                .collect::<Vec<_>>(),
            vec![
                [
                    Some("tags_owner_key".to_string()),
                    Some("u".to_string()),
                    Some("true".to_string()),
                    Some("false".to_string())
                ],
                [
                    Some("tags_pkey".to_string()),
                    Some("p".to_string()),
                    Some("true".to_string()),
                    Some("true".to_string())
                ],
                [
                    Some("tags_slug_key".to_string()),
                    Some("u".to_string()),
                    Some("true".to_string()),
                    Some("false".to_string())
                ],
            ],
            "{}: both UNIQUEs and the PRIMARY KEY are on the server",
            server.flavor
        );
        for (what, state) in [
            ("a UNIQUE NOT NULL key", unique_not_null),
            ("a nullable UNIQUE", nullable),
            ("a non-key column", non_key),
            ("part of a composite key", half_key),
            ("a joined table's non-key column", joined),
        ] {
            assert_eq!(
                state.as_deref(),
                Some("42803"),
                "{}: {what} must not determine the select list (not_in_sql_standard_group_by_clause)",
                server.flavor
            );
        }
    }
}

/// `Scoping::lateral` and `Scoping::distinct_on`: both constructs run on the server today, so the
/// refusal lazyview answers with is its own v1 rule, not a limitation of the source — which is why it
/// has to name the construct (see `unsupported_construct` and
/// `crate::analyzer::build::lateral_refusal`), and why the flags rather than the call sites carry it.
#[tokio::test]
async fn lateral_and_distinct_on_run_on_the_server() {
    let name = "pgsrc::group_scope::lateral_and_distinct_on_run_on_the_server";
    let Some(servers) = servers(name) else {
        return;
    };
    for server in &servers {
        let db = Db::new(server, "gsp_constructs").await.unwrap();
        fixture(&db).await;
        let o = format!("{}.orders", db.schema);
        let i = format!("{}.items", db.schema);
        let lateral = runs(
            &db,
            &format!(
                "SELECT o.id::text, x.n::text FROM {o} o \
                 JOIN LATERAL (SELECT COUNT(*) AS n FROM {i} li WHERE li.order_id = o.id) x ON true \
                 ORDER BY o.id"
            ),
            3,
        )
        .await;
        // Orders 1 and 2 have lines, order 3 has none: the lateral subquery sees the row to its left.
        assert_eq!(
            lateral.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            vec![
                Some("2".to_string()),
                Some("1".to_string()),
                Some("0".to_string())
            ],
            "{}: LATERAL reads the row to its left",
            server.flavor
        );
        let distinct_on = runs(
            &db,
            &format!(
                "SELECT DISTINCT ON (status) status, total::text AS t FROM {o} \
                 ORDER BY status, total DESC"
            ),
            2,
        )
        .await;
        // The highest `total` per status: `DISTINCT ON` keeps one row per group of its expressions,
        // the row `ORDER BY` puts first.
        assert_eq!(
            distinct_on.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            vec![Some("20.0".to_string()), Some("5.0".to_string())],
            "{}: DISTINCT ON keeps one row per group of the given expressions",
            server.flavor
        );
        db.cleanup().await;
    }
}
