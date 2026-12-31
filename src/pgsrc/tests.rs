//! Captured `pg_catalog` rows prove the loader's pure assembly: the column build, the type
//! map's inverse, the key and foreign-key rules and the view refusal. The rows are fixture
//! text (neutral names); the live read is the same SQL over `tokio_postgres`, gated with the
//! pg16 source (`S(pg16)` deferred until the harness pins a PostgreSQL DSN).
//!
//! The last tests are lv-super's rule for this family of 2026-12-09, after two `tokio_postgres`
//! panics in #667: no read of a source row may panic. `catalog.rs`'s shape is pinned mechanically —
//! WHICH helper reads WHICH column, and the `::text` casts that make the catalog's one-byte `"char"`
//! columns readable at all — and the two `Option`s its `LEFT JOIN`s answer are tested as the
//! decisions they carry: a key part with no position is dropped, a nameless one is `keys_from`'s to
//! answer, and a table with no `relkind` is the missing table. `preflight.rs` holds the same guard for
//! the five probes.

use super::catalog::{
    attribute_row, catalog_types, columns_from_pg_rows, fk_row, foreign_keys_from_rows,
    key_part_rows, plain_table_or_refusal, view_refusal, AttributeRow, FkRow, KeyPartRow,
};
use super::row::reads_through;
use crate::catalog::{ColKind, FkAction};
use crate::mv::MvCol;
use crate::source::mysql::keys_from;
use crate::target::postgres::{cell_value, pg_type};
use mysql_async::Value;

fn mv_col(data_type: &str, column_type: &str) -> MvCol {
    MvCol {
        name: "c".into(),
        src_name: "c".into(),
        column_type: column_type.into(),
        data_type: data_type.into(),
        charset: None,
        collation: None,
        nullable: true,
    }
}

fn attr(attname: &str, pg_type: &str, not_null: bool) -> AttributeRow {
    attribute_row(attname, pg_type, not_null, "", "", None)
}

/// One `items` table from captured rows: the identity column stays plain, `attgenerated`
/// fills `Generated` (stored in the image, virtual never), every type lands in the catalog
/// vocabulary the target's map knows, and the keys follow the NOT NULL rule.
#[test]
#[allow(clippy::type_complexity)] // pg_catalog_rows_build_a_table_info: key rows use the statistics tuple's fixed five fields.
fn pg_catalog_rows_build_a_table_info() {
    let rows = vec![
        attribute_row("id", "integer", true, "a", "", None),
        attr("title", "character varying(255)", true),
        attr("body", "text", false),
        attr("total", "numeric(10,2)", true),
        attr("created", "timestamp(6) with time zone", true),
        attr("day", "date", false),
        attr("clock", "time without time zone", false),
        attr("payload", "jsonb", false),
        attr("raw", "bytea", false),
        attr("flag", "boolean", true),
        attr("parent_id", "integer", true),
        attr("ref_id", "integer", true),
        attribute_row("upper_title", "text", false, "", "s", Some("upper(title)")),
        attribute_row("norm", "text", false, "", "v", Some("lower(title)")),
    ];
    let columns = columns_from_pg_rows(rows);
    assert_eq!(columns.len(), 14);
    // The identity column is not generated: its value sits in every row image.
    assert_eq!(
        (
            columns[0].data_type.as_str(),
            columns[0].column_type.as_str()
        ),
        ("integer", "integer")
    );
    assert!(columns[0].generated.is_none());
    assert!(!columns[0].nullable);
    // The inverse of the target's map, per column.
    assert_eq!(
        (
            columns[1].data_type.as_str(),
            columns[1].column_type.as_str()
        ),
        ("varchar", "varchar(255)")
    );
    assert_eq!(
        (
            columns[3].data_type.as_str(),
            columns[3].column_type.as_str()
        ),
        ("decimal", "decimal(10,2)")
    );
    assert_eq!(
        (
            columns[4].data_type.as_str(),
            columns[4].column_type.as_str()
        ),
        ("timestamp", "timestamp(6)")
    );
    assert_eq!(
        (
            columns[6].data_type.as_str(),
            columns[6].column_type.as_str()
        ),
        ("time", "time")
    );
    assert_eq!(columns[7].kind, ColKind::Json);
    assert_eq!(columns[9].column_type, "tinyint(1)");
    assert!(columns[2].nullable);
    // Generated columns: stored reaches the image, virtual never does (`exact_key`).
    let stored = columns[12].generated.as_ref().unwrap();
    assert!(stored.stored && stored.expr == "upper(title)");
    assert!(columns[12].exact_key());
    let virtual_gen = columns[13].generated.as_ref().unwrap();
    assert!(!virtual_gen.stored && virtual_gen.expr == "lower(title)");
    assert!(!columns[13].exact_key());

    // Keys: the PK from the `PRIMARY` row, the unique index over a NOT NULL column, and the
    // unique index over the nullable `body` dropped (several NULL rows are allowed).
    let key_rows: Vec<(String, u64, Option<String>, Option<u64>, String)> = vec![
        ("PRIMARY".into(), 1, Some("id".into()), None, "NO".into()),
        (
            "items_title_key".into(),
            1,
            Some("title".into()),
            None,
            "NO".into(),
        ),
        (
            "items_body_key".into(),
            1,
            Some("body".into()),
            None,
            "YES".into(),
        ),
    ];
    let (pk, unique_keys) = keys_from("items", &key_rows, &columns).unwrap();
    assert_eq!(pk, vec![0]);
    assert_eq!(unique_keys, vec![vec![1]]);

    // Cascades: the two-column cascade and the SET UPDATE kept, the pure restrict skipped.
    let fk_rows: Vec<FkRow> = vec![
        fk_row(
            "links_pair_fkey",
            "parent_id",
            "public",
            "items",
            "id",
            "c",
            "a",
        ),
        fk_row(
            "links_pair_fkey",
            "ref_id",
            "public",
            "items",
            "version",
            "c",
            "a",
        ),
        fk_row(
            "links_single_fkey",
            "title",
            "public",
            "items",
            "slug",
            "a",
            "n",
        ),
        fk_row(
            "links_restricted_fkey",
            "day",
            "public",
            "items",
            "id",
            "a",
            "r",
        ),
    ];
    let cascades = foreign_keys_from_rows("links", &fk_rows, &columns).unwrap();
    assert_eq!(cascades.len(), 2);
    assert_eq!(
        cascades[0].parent,
        ("public".to_string(), "items".to_string())
    );
    assert_eq!(cascades[0].child_cols, vec![10, 11]);
    assert_eq!(
        cascades[0].parent_cols,
        vec!["id".to_string(), "version".to_string()]
    );
    assert_eq!(cascades[0].on_delete, FkAction::Cascade);
    assert_eq!(cascades[1].child_cols, vec![1]);
    assert_eq!(cascades[1].on_update, FkAction::SetNull);
}

/// The whole mapping is the target's map read backwards: every pair `catalog_types` produces
/// is a pair `pg_type` renders back to the PostgreSQL type it came from (the folds — boolean
/// to `smallint`, TIME to text — are the map's own), and `cell_value` parses the inverses it
/// knows with its own text parsers, never new ones.
#[test]
fn pg_type_inverse_matches_the_target_map() {
    let cases = [
        ("smallint", "smallint", "smallint", "smallint"),
        ("integer", "integer", "integer", "integer"),
        ("bigint", "bigint", "bigint", "bigint"),
        ("boolean", "tinyint", "tinyint(1)", "smallint"),
        ("numeric", "decimal", "decimal", "numeric"),
        ("numeric(10,2)", "decimal", "decimal(10,2)", "numeric(10,2)"),
        ("real", "float", "float", "real"),
        ("double precision", "double", "double", "double precision"),
        ("date", "date", "date", "date"),
        (
            "timestamp without time zone",
            "datetime",
            "datetime",
            "timestamp",
        ),
        (
            "timestamp(3) without time zone",
            "datetime",
            "datetime(3)",
            "timestamp(3)",
        ),
        (
            "timestamp(6) with time zone",
            "timestamp",
            "timestamp(6)",
            "timestamp(6) with time zone",
        ),
        ("time without time zone", "time", "time", "text"),
        ("time(3) without time zone", "time", "time(3)", "text"),
        ("bytea", "varbinary", "varbinary", "bytea"),
        ("jsonb", "json", "json", "jsonb"),
        ("json", "json", "json", "jsonb"),
        ("character varying(255)", "varchar", "varchar(255)", "text"),
        ("character(10)", "char", "char(10)", "text"),
        ("text", "text", "text", "text"),
        ("uuid", "text", "text", "text"),
        ("interval", "text", "text", "text"),
        ("bit(4)", "text", "text", "text"),
    ];
    for (pg, data_type, column_type, mapped) in cases {
        let (dt, ct) = catalog_types(pg);
        assert_eq!(
            (dt.as_str(), ct.as_str()),
            (data_type, column_type),
            "inverse of {pg}"
        );
        assert_eq!(
            pg_type(&mv_col(&dt, &ct)),
            mapped,
            "pg_type of the inverse of {pg}"
        );
    }
    // `cell_value` routes the inverses to its parsers (never the bytes fallback).
    assert_eq!(
        cell_value(Some("42"), &mv_col("integer", "integer"), true),
        Value::Int(42)
    );
    assert_eq!(
        cell_value(Some("\\x4142"), &mv_col("varbinary", "varbinary"), true),
        Value::Bytes(b"AB".to_vec())
    );
    assert!(
        !matches!(
            cell_value(Some("838:59:59"), &mv_col("time", "time"), true),
            Value::Bytes(_)
        ),
        "TIME parses as a time"
    );
    assert!(
        !matches!(
            cell_value(
                Some("2024-02-29 23:59:58.000001+00"),
                &mv_col("timestamp", "timestamp(6)"),
                true
            ),
            Value::Bytes(_)
        ),
        "timestamptz parses as a datetime"
    );
}

/// A unique index is a key only over whole NOT NULL columns; a key column the table does not
/// have is broken metadata - a loud error, never a silently shorter key (CA1).
#[test]
#[allow(clippy::type_complexity)] // keys_need_whole_not_null_columns: these key rows use the statistics tuple's fixed five fields.
fn keys_need_whole_not_null_columns() {
    let columns = columns_from_pg_rows(vec![
        attr("id", "integer", true),
        attr("name", "character varying(64)", true),
        attr("note", "text", false),
    ]);
    let rows: Vec<(String, u64, Option<String>, Option<u64>, String)> = vec![
        ("PRIMARY".into(), 1, Some("id".into()), None, "NO".into()),
        (
            "items_note_key".into(),
            1,
            Some("note".into()),
            None,
            "YES".into(),
        ),
    ];
    let (pk, unique) = keys_from("items", &rows, &columns).unwrap();
    assert_eq!(pk, vec![0]);
    assert!(
        unique.is_empty(),
        "a nullable unique column admits several NULL rows"
    );

    let missing: Vec<(String, u64, Option<String>, Option<u64>, String)> =
        vec![("PRIMARY".into(), 1, Some("ghost".into()), None, "NO".into())];
    let err = keys_from("items", &missing, &columns)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("ghost") && err.contains("does not have"),
        "{err}"
    );

    let functional: Vec<(String, u64, Option<String>, Option<u64>, String)> =
        vec![("PRIMARY".into(), 1, None, None, "NO".into())];
    let err = keys_from("items", &functional, &columns)
        .unwrap_err()
        .to_string();
    assert!(err.contains("unusable PRIMARY"), "{err}");
}

/// Only actions that change child rows outside the stream survive, `confdeltype`/
/// `confupdtype` speak the words `FkAction::parse` reads, and a FK naming a column the table
/// does not have is a loud error, never a dropped cascade.
#[test]
fn foreign_keys_keep_only_the_cascading_actions() {
    let columns = columns_from_pg_rows(vec![attr("id", "integer", true)]);
    let rows: Vec<FkRow> = vec![
        fk_row("items_a_fkey", "id", "public", "items", "id", "c", "r"),
        fk_row("items_b_fkey", "id", "public", "items", "id", "n", "a"),
        fk_row("items_c_fkey", "id", "public", "items", "id", "d", "a"),
        fk_row("items_d_fkey", "id", "public", "items", "id", "a", "r"),
    ];
    let kept = foreign_keys_from_rows("links", &rows, &columns).unwrap();
    assert_eq!(kept.len(), 3, "the pure restrict stays out");
    assert_eq!(kept[0].on_delete, FkAction::Cascade);
    assert_eq!(kept[1].on_delete, FkAction::SetNull);
    assert_eq!(
        kept[2].on_delete,
        FkAction::SetNull,
        "SET DEFAULT is the map's SetNull row"
    );

    let broken = vec![fk_row(
        "items_x_fkey",
        "ghost",
        "public",
        "items",
        "id",
        "c",
        "a",
    )];
    let err = foreign_keys_from_rows("links", &broken, &columns)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("items_x_fkey") && err.contains("ghost") && err.contains("does not have"),
        "{err}"
    );
}

/// A view is refused as a source table, and the refusal names the statement the base tables
/// actually need.
#[test]
fn views_are_refused_naming_replica_identity() {
    let err = view_refusal("public", "items").to_string();
    assert!(err.contains("public.items"), "{err}");
    assert!(err.contains("REPLICA IDENTITY"), "{err}");
    assert!(err.contains("is a view"), "{err}");
}

/// The rule lv-super set for this family on 2026-12-09 (after two `tokio_postgres` panics in #667:
/// no read of a source row may panic), for the loader half of it — the half
/// [`a_pgsrc_row_is_never_read_with_get`] states as "no `.get(`", which this test sharpens into the
/// map of WHICH read is nullable. Mechanical, because the property is about every read `catalog.rs`
/// has now and will have later: it names no row read outside [`super::catalog::col`], the loader's
/// one reader. The counts are the loader's nullability map — the columns its `LEFT JOIN`s can leave
/// `NULL` are read as `Option` and the rest are not — so a read that drops its `Option`, the change
/// that puts a panic back on the path a `Relation` message takes, fails here. The five probes'
/// counterpart is `no_probe_row_read_can_panic`, in `preflight.rs`.
#[test]
fn the_loader_reads_every_row_without_panicking() {
    let source = include_str!("catalog.rs");
    // The panic-free half, line by line, as `a_pgsrc_row_is_never_read_with_get` states it, plus the
    // one read that is allowed: `col`'s `try_get`, and exactly one of them.
    let mut try_gets = Vec::new();
    for (n, line) in source.lines().enumerate() {
        let code = line.split("//").next().unwrap_or(line);
        assert!(
            !code.contains(".get("),
            "catalog.rs:{} reads a row with `.get(`, which panics on a type or NULL this loader did \
             not declare: {line}",
            n + 1,
        );
        if code.contains("try_get") {
            try_gets.push(n + 1);
        }
    }
    assert_eq!(
        try_gets.len(),
        1,
        "`col` is the loader's one reader, so exactly one line may name `try_get`: {try_gets:?}"
    );

    let used = |reader: &str, needle: &str| reads_through(source, reader, needle);
    // Every column goes through `col`, and the nullability is spelled in the call: `col::<Option<…>>`
    // is a column a `LEFT JOIN` (or a missing row) can answer `NULL` for, plain `col` a column that
    // cannot. Those spellings are the map, so the change that puts a panic back on the path a
    // `Relation` message takes — one of the four below read without its `Option` — fails here.
    //
    // The existence read: `pg_class.relkind`, the loader's first `Option` — its `None` is the missing
    // table — and the statement has no non-null column to read beside it. It lives in the planner's
    // loader, which `load_table_pg` calls (E3a), so the reader and the planner read one way.
    assert_eq!(
        used("planner_table_pg", "col"),
        0,
        "the existence read is all `Option`"
    );
    assert_eq!(
        used("planner_table_pg", "col::<Option<String>>"),
        1,
        "and it is spelled as the `Option` it is"
    );
    assert_eq!(
        used("load_table_pg", "col"),
        0,
        "the reader's loader reads no row of its own"
    );
    // The columns: `attname`, the `format_type` text and the two `"char"` flags cast to text, the
    // `attnotnull` bool, and the generated column's expression — the one `pg_attrdef` `LEFT JOIN`
    // leaves `NULL`.
    assert_eq!(used("read_attributes", "col"), 5, "COLUMNS_SQL");
    assert_eq!(
        used("read_attributes", "col::<Option<&str>>"),
        1,
        "COLUMNS_SQL: the generated column's expression"
    );
    // The key parts: the ordinal is `WITH ORDINALITY` under a `LEFT JOIN LATERAL` and the column name
    // is `pg_attribute`'s `LEFT JOIN`, so both are read as `Option` and
    // [`super::catalog::key_part_rows`] is what each one costs.
    assert_eq!(used("load_keys", "col"), 2, "KEYS_SQL");
    assert_eq!(
        used("load_keys", "col::<Option<i64>>"),
        1,
        "KEYS_SQL: the part's position"
    );
    assert_eq!(
        used("load_keys", "col::<Option<String>>"),
        1,
        "KEYS_SQL: the part's column name"
    );
    // The foreign keys: seven columns, every one of them reached through a `JOIN` that drops the row
    // rather than null-fills it — so no `Option` among them, and a `NULL` there is an error.
    assert_eq!(used("load_foreign_keys", "col"), 7, "FK_SQL");
    for spelling in [
        "col::<Option<String>>",
        "col::<Option<&str>>",
        "col::<Option<i64>>",
    ] {
        assert_eq!(
            used("load_foreign_keys", spelling),
            0,
            "FK_SQL: every join drops the row, so {spelling} has no column here"
        );
    }

    // And the one-byte `"char"` columns this loader reads as text — each carries its cast, because
    // `"char"` is `i8` to `tokio_postgres` and `String` would be the wrong Rust type for it.
    for cast in [
        "c.relkind::text",
        "a.attidentity::text",
        "a.attgenerated::text",
        "con.confdeltype::text",
        "con.confupdtype::text",
    ] {
        assert!(
            source.contains(cast),
            "the loader reads the `\"char\"` column `{cast}` without casting it to text"
        );
    }
}

/// The `relkind` read of the loader, and the three decisions its `Option` carries: no kind at all is
/// the missing table, `r` is what a source is, `v` survives so `pg_views` can answer and the view's
/// own refusal (the one that prints the `REPLICA IDENTITY` its base tables need) can be given, and
/// every other kind is refused by name. The same shape rule `preflight::table_refusals` holds for the
/// probes — reached here without a server, because a wrong shape is a refusal, never a panic.
#[test]
fn the_loader_refuses_the_shape_its_relkind_read_found() {
    for kind in ["r", "v"] {
        assert_eq!(
            plain_table_or_refusal("public", "items", Some(kind)).unwrap(),
            kind,
            "`{kind}` reaches the reader that needs the server"
        );
    }

    // `None` — the `pg_class` row that is not there, or the one with no kind: the missing table, named.
    let error = plain_table_or_refusal("public", "items", None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("public.items"), "{error}");
    assert!(
        error.contains("does not exist on the PostgreSQL source"),
        "{error}"
    );
    assert!(!error.contains("not a plain table"), "{error}");

    // A kind that streams no rows of its own: partitioned root, foreign table, materialized view.
    for kind in ["p", "f", "m"] {
        let error = plain_table_or_refusal("public", "items", Some(kind))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("relkind `{kind}`")),
            "{kind}: {error}"
        );
        assert!(error.contains("not a plain table"), "{kind}: {error}");
    }
}

/// The two nullable reads of the key parts, off captured rows: a part the `LEFT JOIN LATERAL … WITH
/// ORDINALITY` gave no position to is the all-NULL row of an empty `indkey` (#689's reading: an index
/// with no key columns is a shape this loader does not serve), so it is refused by the index's name —
/// an `Err`, where reading the `NULL` as an `i64` would panic the session that reads a `Relation`
/// message. A part the `pg_attribute` join left nameless keeps its `None` and is `keys_from`'s
/// decision: its unique index goes, its primary key is refused.
#[test]
fn a_key_part_without_its_position_is_refused_and_a_nameless_one_is_keyed_out() {
    let columns = columns_from_pg_rows(vec![
        attr("id", "integer", true),
        attr("name", "text", false),
    ]);

    // The positioned parts survive in the order the statement ordered them, and the ordinal becomes
    // the part's position.
    let rows: Vec<KeyPartRow> = vec![
        ("PRIMARY".into(), Some(1), Some("id".into()), "NO".into()),
        (
            "items_name_key".into(),
            Some(1),
            Some("name".into()),
            "YES".into(),
        ),
    ];
    let parts = key_part_rows(&rows).unwrap();
    assert_eq!(
        parts
            .iter()
            .map(|p| (p.0.as_str(), p.1, p.2.as_deref()))
            .collect::<Vec<_>>(),
        vec![
            ("PRIMARY", 1, Some("id")),
            ("items_name_key", 1, Some("name"))
        ],
        "{parts:?}"
    );
    // The nullable `name` is not a key of its own, so `keys_from` answers the primary key alone.
    let (pk, unique) = keys_from("items", &parts, &columns).unwrap();
    assert_eq!(pk, vec![0], "`id` is the primary key");
    assert!(
        unique.is_empty(),
        "a nullable column is no unique key: {unique:?}"
    );

    // The `NULL` ordinal: refused, and named, and not a panic.
    let error = key_part_rows(&[(
        "items_name_key".into(),
        None,
        Some("name".into()),
        "NO".into(),
    )])
    .unwrap_err()
    .to_string();
    assert!(error.contains("items_name_key"), "{error}");
    assert!(error.contains("no ordinal"), "{error}");

    // The other `LEFT JOIN`: a part with no column name reaches `keys_from` as `None`, which is where
    // it is answered — refused on a primary key, by the name the catalog did not give.
    let functional = key_part_rows(&[("PRIMARY".into(), Some(1), None, "NO".into())]).unwrap();
    let error = keys_from("items", &functional, &columns)
        .unwrap_err()
        .to_string();
    assert!(error.contains("unusable PRIMARY"), "{error}");
    assert!(error.contains("(functional)"), "{error}");
    let dropped = keys_from(
        "items",
        &key_part_rows(&[("items_name_key".into(), Some(1), None, "NO".into())]).unwrap(),
        &columns,
    )
    .unwrap();
    assert!(
        dropped.0.is_empty() && dropped.1.is_empty(),
        "an index whose part has no name is no key: {dropped:?}"
    );
}
/// lv-super's rule for the PostgreSQL source, as a check rather than as a review comment: a
/// server row is read with `try_get` on the column's real type and nullability, never with
/// `Row::get` — `get` **panics** on a value whose type it does not match and on a NULL the caller
/// did not declare. That is not a style preference here: these reads run where a panic has no
/// listener. `Slot::current` is on the way to streaming, and the catalog loader runs on the
/// `Relation` message, mid-session, so a panic is a dead replication session with an operator
/// facing a log line instead of an error.
///
/// So the two files that read catalog rows carry no `.get(` at all: the reads are
/// [`super::catalog::col`], which names the column and what is expected of it, the four named reads
/// in [`super::slot::Slot::current`] and `Slot::create`, and the two of
/// [`super::slot::read_keep_size`]. A future lookup that is not a row
/// read (a `HashMap::get` of a cache, say) is the one thing that would trip this legitimately, and
/// it belongs somewhere the rule does not speak about rows — this file's audit is of row reads, and
/// the message says so.
#[test]
fn a_pgsrc_row_is_never_read_with_get() {
    for (name, src) in [
        ("src/pgsrc/catalog.rs", include_str!("catalog.rs")),
        ("src/pgsrc/slot.rs", include_str!("slot.rs")),
    ] {
        for (n, line) in src.lines().enumerate() {
            let code = line.split("//").next().unwrap_or(line);
            assert!(
                !code.contains(".get("),
                "{name}:{} reads a row with `.get(`, which panics on a type or NULL this loader \
                 did not declare — read it with `try_get` on the column's real type and \
                 nullability: {line}",
                n + 1,
            );
        }
    }
}
