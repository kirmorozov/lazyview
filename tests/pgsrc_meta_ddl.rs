//! PostgreSQL as the metadata store (PR #667 r2): the DDL of `src/meta/postgres.rs`, said to a
//! real server.
//!
//! Why a server and not only the lib tests: `src/meta/postgres.rs` renders its own SQL, so a
//! lib test can only read that rendering back — there, `"name" VARCHAR(64) COLLATE "C" NOT
//! NULL` is a string. Everything this suite asserts is the server's answer instead: that the
//! rendered DDL is accepted and creates what the code means, table by table and column by
//! column (1); that the translated migration list really converges a table of an earlier
//! install onto the fresh one, rows included, whichever prefix of the list is still missing
//! (2); that the LSN text survives the column it is stored in, guards and epoch fence included
//! (3); that a run with nothing to migrate touches nothing — no DDL, and no privilege asked
//! of an account that holds none, the rule #666 kept (4); and that the overview an older build
//! made over a definitions table that has since moved is noticed through the catalog and
//! replaced, on the question that answers `NULL` for it — a `NULL` read as `bool` is a panic in
//! `tokio_postgres`, and this is the case that says so (5).
//!
//! The server found both defects this round fixes, and the suite is the proof of each: the
//! overview's freshness check compared `pg_catalog.pg_get_viewdef`'s text against the **quoted** name of
//! the definitions schema, which the server prints unquoted for a plain lowercase one, so every
//! start of a lowercase install re-created the view (a lock on it, for nothing); and a table
//! that came up through the migrations kept no `uq_lazyview_name` index at all, because the
//! constraint lives in `create_defs` while the list is additive — so the two paths did not end
//! alike. Column order is compared nowhere here: the module's own rule is that it carries no
//! meaning in this family, and a table the migrations brought up has the dropped columns' holes
//! where the fresh one does not.
//!
//! Gated like every other PostgreSQL leg: the servers come from `LAZYVIEW_TEST_PG_DSNS`, and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` (which CI's PostgreSQL jobs always set) turns a missing one into
//! a failure instead of a printed SKIP. These are ordinary tables, not a replication slot, so it
//! is not the source floor that bounds the list: the suite runs on every major CI boots as a
//! target, pg17 through pg19, and the target's own floor (`MIN_TARGET_MAJOR`, the owner's
//! 2026-12-06 ruling) is the same 17.

mod common;

use std::collections::BTreeSet;

use anyhow::{ensure, Context, Result};
use common::pg;
use lazyview::meta::postgres;
use lazyview::meta::{self, MetaConn, SetupRequired, DEFS, STATE, STATUS};
use lazyview::pgsrc::slot::cursor_text;
use lazyview::source::Flavor;
use tokio_postgres::Client;

const TEST: &str = "pgsrc_meta_ddl_full_schema_migrations_and_position_converge";

/// The status row this scenario claims, and the epoch its claim wrote: a fresh row carries the
/// column's `DEFAULT 0`, which is the epoch the save must accept.
const INSTANCE: &str = "lvn-meta-ddl";
const EPOCH: i64 = 0;

/// One column of lazyview's own tables as the code says it is: the name, the
/// `information_schema` type, whether it is NOT NULL, its length (`varchar`/`char` only) and
/// its `column_default` — `""` for none, and a leading `~` for a text the server writes itself
/// (a serial's `nextval`), which names a sequence this file cannot spell ahead of the create.
type Decl = (&'static str, &'static str, bool, Option<i32>, &'static str);

/// What the DDL of `src/meta/postgres.rs` owes the server, spelled independently of it. The lib
/// tests read the rendered strings; a suite that parsed them to learn what to expect would prove
/// nothing, so the shape is restated here — a column dropped, retyped, relaxed or defaulted
/// differently than the code intends fails against this list.
const DECLARED: &[(&str, &[Decl])] = &[
    (
        DEFS,
        &[
            ("id", "bigint", true, None, "~nextval("),
            ("name", "character varying", false, Some(64), ""),
            ("definition", "text", true, None, ""),
            ("statements", "text", false, None, ""),
            ("targets", "character varying", false, Some(255), ""),
            ("enabled", "boolean", true, None, "true"),
            ("rebuild", "bigint", true, None, "0"),
            (
                "created_at",
                "timestamp with time zone",
                true,
                None,
                "now()",
            ),
            (
                "updated_at",
                "timestamp with time zone",
                true,
                None,
                "now()",
            ),
        ],
    ),
    (
        STATE,
        &[
            ("name", "character varying", true, Some(64), ""),
            ("target", "character varying", true, Some(64), ""),
            ("definition_id", "bigint", true, None, ""),
            ("definition_hash", "character", true, Some(16), ""),
            ("mode", "character varying", true, Some(16), ""),
            ("detail", "character varying", false, Some(255), ""),
            ("route", "character varying", false, Some(16), ""),
            ("access", "text", false, None, ""),
            ("state", "character varying", true, Some(16), ""),
            ("managed", "boolean", true, None, "false"),
            ("rebuild_served", "bigint", true, None, "0"),
            ("last_error", "text", false, None, ""),
            ("failed_indexes", "text", false, None, ""),
            ("pending_indexes", "text", false, None, ""),
            ("built_indexes", "text", false, None, ""),
            ("carry_indexes", "text", false, None, ""),
            ("resume_at", "text", false, None, ""),
            ("refreshed_at", "timestamp with time zone", false, None, ""),
            (
                "updated_at",
                "timestamp with time zone",
                true,
                None,
                "now()",
            ),
        ],
    ),
    (
        STATUS,
        &[
            ("instance_id", "character varying", true, Some(64), ""),
            ("binlog_cursor", "text", false, None, ""),
            ("epoch", "bigint", true, None, "0"),
            ("server_identity", "text", false, None, ""),
            (
                "updated_at",
                "timestamp with time zone",
                true,
                None,
                "now()",
            ),
        ],
    ),
];

/// The migration list of `src/meta/postgres.rs`, in its order, restated for the same reason as
/// the list above (and the lib test `pg_migrations_translate_the_mysql_list` pins that order
/// against the MySQL list, so the two cannot drift apart quietly). Everything in it is droppable:
/// the columns that hold a primary key are core and stay.
const MIGRATIONS: &[(&str, &str)] = &[
    (DEFS, "name"),
    (DEFS, "targets"),
    (DEFS, "statements"),
    (DEFS, "enabled"),
    (DEFS, "rebuild"),
    (DEFS, "created_at"),
    (DEFS, "updated_at"),
    (STATE, "detail"),
    (STATE, "managed"),
    (STATUS, "epoch"),
    (STATUS, "binlog_cursor"),
    (STATUS, "server_identity"),
    (STATE, "route"),
    (STATE, "access"),
    (STATE, "rebuild_served"),
    (STATE, "failed_indexes"),
    (STATE, "pending_indexes"),
    (STATE, "built_indexes"),
    (STATE, "carry_indexes"),
    (STATE, "resume_at"),
];

/// The whole index footprint of the three tables: two primary keys, the definitions' name
/// uniqueness, and nothing else. `unique`/`primary` are `pg_catalog.pg_index`'s flags, `cols` the key
/// columns in key order.
const INDEXES: &[(&str, &str, bool, bool, &str)] = &[
    (DEFS, "_lazyview_pkey", true, true, "id"),
    (DEFS, "uq_lazyview_name", true, false, "name"),
    (STATE, "_lazyview_state_pkey", true, true, "name,target"),
    (STATUS, "_lazyview_status_pkey", true, true, "instance_id"),
];

/// The columns of the convenience view, in order — the one order this family does fix, because
/// it is what a reader of `_lazyview_overview` sees by position.
const VIEW_COLUMNS: &[&str] = &[
    "id",
    "name",
    "target",
    "enabled",
    "state",
    "mode",
    "detail",
    "route",
    "access",
    "last_error",
    "failed_indexes",
    "refreshed_at",
    "definition_updated_at",
    "definition",
];

/// The logical shape of both schemas: tables, view, every column with its type, nullability,
/// length, default and collation, every index by name and key, every constraint, the view's text
/// and the serial's sequence. A set, and deliberately without any physical number (oids, attnums,
/// filenodes): this is what the fresh path and every migrated path must agree on.
const SHAPE_SQL: &str = "
SELECT 'rel|' || n.nspname || '|' || c.relname || '|' || c.relkind::text
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1) AND c.relkind IN ('r','v','S')
UNION ALL
SELECT 'col|' || col.table_schema || '|' || col.table_name || '|' || col.column_name
       || '|' || col.data_type || '|' || col.is_nullable || '|'
       || COALESCE(col.character_maximum_length::text, '-') || '|'
       || COALESCE(col.column_default, '-') || '|' || COALESCE(col.collation_name, '-')
  FROM information_schema.columns col
 WHERE col.table_schema = ANY($1)
UNION ALL
SELECT 'idx|' || n.nspname || '|' || t.relname || '|' || ic.relname || '|' || i.indisunique::text
       || '|' || i.indisprimary::text || '|' ||
       (SELECT string_agg(a.attname, ',' ORDER BY k.ord)
          FROM unnest(i.indkey) WITH ORDINALITY k(at, ord)
          JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.at)
  FROM pg_catalog.pg_index i
  JOIN pg_catalog.pg_class t ON t.oid = i.indrelid AND t.relkind = 'r'
  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
 WHERE n.nspname = ANY($1)
UNION ALL
SELECT 'con|' || n.nspname || '|' || c.relname || '|' || con.conname || '|' || con.contype::text
       || '|' || pg_catalog.pg_get_constraintdef(con.oid)
  FROM pg_catalog.pg_constraint con
  JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1)
UNION ALL
SELECT 'vw|' || n.nspname || '|' || c.relname || '|' || pg_catalog.pg_get_viewdef(c.oid, true)
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1) AND c.relkind = 'v'";

/// The physical state of both schemas, for the before/after pair that proves a run issued no
/// DDL: everything DDL writes or rewrites is here (a new oid for a created object, a new `attnum`
/// for an added column, a new `adbin` for a changed default, a new oid and rewrite for a replaced
/// view, a new `description` for a commented one), and nothing a backend does to the data is (no
/// `reltuples`, no `relallvisible`, no statistics — the stats collector must not be able to make
/// a clean run look like a migrating one). The comment branch picks the table's own comment by
/// `objsubid = 0`, not by the catalog the row describes: that column answers to `classid` up to
/// pg16 and to `classoid` from pg17 (the servers found the first name), so naming either would
/// pin this suite to a major. The grid has not booted a 16 server since the target floor of
/// 2026-12-06, but the statement keeps the spelling that answers on both sides of it: a suite
/// that only works on the majors CI happens to run is a suite that cannot be run anywhere else.
const WATERMARK_SQL: &str = "
SELECT 'cls|' || n.nspname || '|' || c.relname || '|' || c.relkind::text || '|' || c.oid::text || '|'
       || COALESCE(c.relfilenode::text, '0') || '|' || c.relnatts::text || '|' || COALESCE(c.relam::text, '-')
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1) AND c.relkind IN ('r','v','S')
UNION ALL
SELECT 'att|' || n.nspname || '|' || c.relname || '|' || a.attname || '|' || a.attnum || '|'
       || a.atttypid::regtype::text || '|' || a.attnotnull::text || '|' || COALESCE(a.atttypmod::text, '-')
       || '|' || a.attisdropped::text || '|'
       || COALESCE((SELECT o.collname FROM pg_catalog.pg_collation o WHERE o.oid = a.attcollation), '-')
  FROM pg_catalog.pg_attribute a
  JOIN pg_catalog.pg_class c ON c.oid = a.attrelid AND c.relkind IN ('r','v','S')
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1) AND a.attnum > 0
UNION ALL
SELECT 'def|' || n.nspname || '|' || c.relname || '|' || d.adnum::text || '|' || d.adbin::text
  FROM pg_catalog.pg_attrdef d
  JOIN pg_catalog.pg_class c ON c.oid = d.adrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1)
UNION ALL
SELECT 'con|' || n.nspname || '|' || c.relname || '|' || con.conname || '|' || con.contype::text
       || '|' || con.oid::text || '|' || con.conkey::text
  FROM pg_catalog.pg_constraint con
  JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1)
UNION ALL
SELECT 'idx|' || n.nspname || '|' || t.relname || '|' || ic.relname || '|' || i.indrelid::text || '|'
       || i.indexrelid::text || '|' || i.indisunique::text || '|' || i.indisprimary::text || '|'
       || i.indkey::text || '|' || i.indnatts::text
  FROM pg_catalog.pg_index i
  JOIN pg_catalog.pg_class t ON t.oid = i.indrelid AND t.relkind = 'r'
  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
 WHERE n.nspname = ANY($1)
UNION ALL
SELECT 'rw|' || n.nspname || '|' || c.relname || '|' || r.oid::text || '|'
       || COALESCE(pg_catalog.pg_get_viewdef(c.oid, true), '-')
  FROM pg_catalog.pg_rewrite r
  JOIN pg_catalog.pg_class c ON c.oid = r.ev_class
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1) AND c.relkind = 'v'
UNION ALL
SELECT 'cmt|' || n.nspname || '|' || c.relname || '|' || COALESCE(d.description, '-')
  FROM pg_catalog.pg_description d
  JOIN pg_catalog.pg_class c ON c.oid = d.objoid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = ANY($1) AND d.objsubid = 0";

fn qid(id: &str) -> String {
    format!("\"{}\"", id.replace('"', "\"\""))
}

/// The arm the engine will build once the config path exists (S5d-2), made directly: this suite
/// proves the DDL, not the road to it, so it hands `ensure`/`verify` the client and the schema
/// exactly as `MetaConn::Postgres` will.
fn arm<'a>(client: &'a Client, schema: &'a str) -> MetaConn<'a> {
    MetaConn::Postgres { client, schema }
}

/// The schema one required table lives in: the definitions table is the management user's and
/// may be a schema of its own, every other table is lazyview's.
fn table_schema<'a>(table: &str, schema: &'a str, defs_schema: &'a str) -> &'a str {
    if table == DEFS {
        defs_schema
    } else {
        schema
    }
}

#[tokio::test]
async fn pgsrc_meta_ddl_full_schema_migrations_and_position_converge() {
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    for server in &servers {
        // The two halves of finding (A): the definitions schema as a plain lowercase install
        // creates it, and as a management user with a quoted, mixed-case name creates it. The
        // view check must not care which — and only the mixed-case one ever worked.
        let mut dbs = Vec::new();
        let mut results = Vec::new();
        for (tag, defs_schema) in [("pgmref", "lv_defs"), ("pgmmix", "Lv_Defs")] {
            let db = pg::new_pg_db(server, tag)
                .await
                .with_context(|| {
                    format!(
                        "[{}] fresh database for the {defs_schema} scenario",
                        server.flavor
                    )
                })
                .expect("a fresh database on the PostgreSQL target");
            dbs.push(db.clone());
            results.push((
                defs_schema,
                run_scenario(&db, defs_schema)
                    .await
                    .with_context(|| format!("[{}] scenario {}", server.flavor, db.schema)),
            ));
        }
        // The databases go whether the scenarios passed or not: a failure must not leave a
        // schema behind for CI's leftover cleanup to find.
        pg::drop_dbs(&dbs)
            .await
            .with_context(|| format!("[{}] dropping this scenario's databases", server.flavor))
            .expect("the scenario's databases go away");
        for (defs_schema, r) in results {
            r.unwrap_or_else(|e| panic!("[{}] {defs_schema}: {e:#}", server.flavor));
        }
    }
}

/// The five steps, on one fresh database of one server, with the definitions table in
/// `defs_schema` — a schema of its own, as on any install whose management user keeps one.
async fn run_scenario(db: &pg::PgDb, defs_schema: &str) -> Result<()> {
    let client = db.client().await?;
    let schema = db.schema.as_str();
    client
        .batch_execute(&format!("CREATE SCHEMA {}", qid(defs_schema)))
        .await
        .with_context(|| format!("CREATE SCHEMA {defs_schema} (the management user's)"))?;

    // (1) The full DDL on a fresh schema, and every object the code says it makes.
    meta::ensure(arm(&client, schema), schema, defs_schema)
        .await
        .context("step 1: ensure on a fresh schema")?;
    check_declared(&client, schema, defs_schema)
        .await
        .context("step 1: the schema is not what the code says it is")?;
    let reference = shape(&client, schema, defs_schema)
        .await
        .context("step 1: reading the reference shape")?;

    // (2) Every migration, in list order, from each earlier version of the schema the list
    // supports: `from` is how far into the list that install had already got.
    for from in 0..=MIGRATIONS.len() {
        rewind(&client, schema, defs_schema, from)
            .await
            .with_context(|| {
                format!("step 2: rewinding to the version before MIGRATIONS[{from}]")
            })?;
        meta::ensure(arm(&client, schema), schema, defs_schema)
            .await
            .with_context(|| format!("step 2: ensure had to apply MIGRATIONS[{from}..]"))?;
        let got = shape(&client, schema, defs_schema)
            .await
            .with_context(|| format!("step 2: reading the shape after MIGRATIONS[{from}..]"))?;
        ensure!(
            got == reference,
            "MIGRATIONS[{from}..] did not converge on the fresh schema.\n  only in the migrated \
             one:{}\n  only in the fresh one:{}",
            list_diff(&got, &reference),
            list_diff(&reference, &got)
        );
        check_backfill(&client, schema, defs_schema)
            .await
            .with_context(|| format!("step 2: the columns MIGRATIONS[{from}..] added back"))?;
    }

    // (3) The saved position, through the real column.
    position_round_trip(&client, schema)
        .await
        .context("step 3: the saved position does not round-trip the column")?;

    // (4) A second run on the converged schema: nothing written, and nothing asked for.
    let before = watermark(&client, schema, defs_schema)
        .await
        .context("step 4: the catalog before the second run")?;
    meta::ensure(arm(&client, schema), schema, defs_schema)
        .await
        .context("step 4: ensure on the converged schema")?;
    let after = watermark(&client, schema, defs_schema)
        .await
        .context("step 4: the catalog after the second run")?;
    ensure!(
        before == after,
        "a run with nothing to migrate wrote DDL.\n  only after the run:{}\n  only before it:{}",
        list_diff(&after, &before),
        list_diff(&before, &after)
    );
    ensure_asks_no_privilege(&client, schema, defs_schema)
        .await
        .context("step 4: a run with nothing to migrate asked for a privilege")?;
    search_path_changes_nothing(&client, schema, defs_schema)
        .await
        .context("step 4: a shadowed catalog on the search path changed the answer")?;

    // (5) The overview an older build made, over a definitions table the management user has
    // since moved: the catalog question is what says it is stale, and for such a view that
    // answer is NULL — the case that must not panic (lv-super's guard finding on #667).
    stale_overview_is_recreated(&client, schema, defs_schema)
        .await
        .context("step 5: the overview of a moved definitions table")?;

    // The operations run accepts the converged schema, and reports one absent column once.
    meta::verify(arm(&client, schema), schema, defs_schema)
        .await
        .context("the operations run refused a schema it must accept")?;
    verify_names_the_counter_once(&client, schema, defs_schema)
        .await
        .context("verify does not report the definitions counter as it should")?;
    Ok(())
}

/// Whether the overview's rewrite rule depends on *this* definitions table — the suite's own
/// reading of the question the start asks, restated on purpose: if the two ever disagree, the
/// case below stops meaning what it says.
async fn overview_reads(client: &Client, schema: &str, defs_schema: &str) -> Result<bool> {
    let rows = client
        .query(
            "SELECT 1 FROM pg_catalog.pg_depend dep \
               JOIN pg_catalog.pg_rewrite rw ON rw.oid = dep.objid \
               JOIN pg_catalog.pg_class c ON c.oid = rw.ev_class \
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'v' \
                AND dep.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass \
                AND dep.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass \
                AND dep.refobjid = pg_catalog.to_regclass($3)",
            &[
                &schema.to_string(),
                &postgres::OVERVIEW.to_string(),
                &format!("{}.{}", qid(defs_schema), qid(DEFS)),
            ],
        )
        .await
        .context("asking which definitions table the overview reads")?;
    Ok(!rows.is_empty())
}

/// The moved-definitions case: the view an older build left behind, reading a definitions table
/// in the schema the management user has moved on from. `ensure` must notice through the catalog
/// and replace it — and must not die doing it: the dependency question for such a view answers
/// `NULL`, and a `NULL` read as `bool` is a panic in `tokio_postgres` (lv-super's guard finding on
/// #667, the same class as the `octet_length` panic the servers found first). The rewrite rule is
/// the one thing that may move, which is also the proof it moved for *this* reason.
async fn stale_overview_is_recreated(
    client: &Client,
    schema: &str,
    defs_schema: &str,
) -> Result<()> {
    // The schema the definitions table used to live in, with a copy of the table in it: same
    // columns and defaults, so the view over it is a rendering the current code would accept in
    // every other respect — only its dependency is wrong.
    let moved = format!("{defs_schema}_moved");
    let mq = qid(&moved);
    client
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS {mq};\
             CREATE TABLE {mq}.{} (LIKE {}.{} INCLUDING DEFAULTS)",
            qid(DEFS),
            qid(defs_schema),
            qid(DEFS)
        ))
        .await
        .with_context(|| format!("the moved definitions table in {moved}"))?;
    client
        .batch_execute(&format!(
            "CREATE OR REPLACE VIEW {}.{} AS
SELECT d.\"id\", COALESCE(d.\"name\", s.\"name\", '#' || d.\"id\"::text) AS \"name\", s.\"target\", \
       d.\"enabled\", s.\"state\", s.\"mode\", s.\"detail\", s.\"route\", s.\"access\", \
       s.\"last_error\", s.\"failed_indexes\", s.\"refreshed_at\", \
       d.\"updated_at\" AS \"definition_updated_at\", d.\"definition\"
FROM {}.{} d LEFT JOIN {}.{} s ON s.\"definition_id\" = d.\"id\"",
            qid(schema),
            qid(postgres::OVERVIEW),
            mq,
            qid(DEFS),
            qid(schema),
            qid(STATE)
        ))
        .await
        .context("the overview the old build made, over the moved definitions table")?;
    ensure!(
        !overview_reads(client, schema, defs_schema).await?,
        "the stale view this case built already reads {}.{} — it proves nothing",
        qid(defs_schema),
        DEFS
    );
    let before = watermark(client, schema, defs_schema)
        .await
        .context("the catalog before the moved-definitions run")?;
    // The call that used to panic: the dependency answer for this view is `NULL`.
    meta::ensure(arm(client, schema), schema, defs_schema)
        .await
        .with_context(|| format!("ensure over the moved definitions table in {moved}"))?;
    let after = watermark(client, schema, defs_schema)
        .await
        .context("the catalog after the moved-definitions run")?;
    ensure!(
        overview_reads(client, schema, defs_schema).await?,
        "ensure left {}.{} reading the moved definitions table instead of {}.{}",
        qid(schema),
        postgres::OVERVIEW,
        qid(defs_schema),
        DEFS
    );
    // The view's own rewrite rule, and nothing beside it.
    let turned: Vec<&String> = after.difference(&before).collect();
    let gone: Vec<&String> = before.difference(&after).collect();
    let names_the_view =
        |line: &str| line.starts_with(&format!("rw|{schema}|{}|", postgres::OVERVIEW));
    ensure!(
        turned.len() == 1
            && gone.len() == 1
            && names_the_view(turned[0])
            && names_the_view(gone[0]),
        "the moved-definitions run changed more than the overview's rewrite rule.\n  \
         appeared:{}\n  disappeared:{}",
        list_diff(&after, &before),
        list_diff(&before, &after)
    );
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {mq} CASCADE"))
        .await
        .with_context(|| format!("DROP SCHEMA {moved}"))?;
    Ok(())
}

/// (1) Every table, view, column, type, default, index and constraint the code says exists — and
/// nothing beside them.
async fn check_declared(client: &Client, schema: &str, defs_schema: &str) -> Result<()> {
    let both = vec![schema.to_string(), defs_schema.to_string()];
    for (table, cols) in DECLARED {
        let sch = table_schema(table, schema, defs_schema);
        let rows = client
            .query(
                "SELECT column_name, data_type, is_nullable, character_maximum_length, \
                        column_default, collation_name \
                 FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2",
                &[&sch.to_string(), &table.to_string()],
            )
            .await
            .with_context(|| format!("the columns of {sch}.{table}"))?;
        for &(name, ty, not_null, len, def) in *cols {
            let row = rows
                .iter()
                .find(|r| r.get::<_, String>(0) == name)
                .with_context(|| format!("{sch}.{table}.{name} is missing"))?;
            let got_ty: String = row.get(1);
            ensure!(got_ty == ty, "{sch}.{table}.{name} is {got_ty}, not {ty}");
            let is_null = row.get::<_, String>(2) == "YES";
            ensure!(
                is_null == !not_null,
                "{sch}.{table}.{name} is nullable {}, want {}",
                row.get::<_, String>(2),
                if not_null { "NOT NULL" } else { "NULL" }
            );
            let got_len: Option<i32> = row.get(3);
            ensure!(
                got_len == len,
                "{sch}.{table}.{name} length {got_len:?}, want {len:?}"
            );
            let got_def: Option<String> = row
                .get::<_, Option<String>>(4)
                // The server prints a `pg_catalog` function unqualified when it is visible on
                // the search path, so the rendering of `DEFAULT pg_catalog.now()` is the
                // deparser's choice, not the code's: what this assertion is about is which
                // function fills the column, and dropping the schema from both sides says that.
                .map(|d| d.replace("pg_catalog.", ""));
            match def.strip_prefix('~') {
                Some(prefix) => ensure!(
                    got_def.as_deref().is_some_and(|d| d.starts_with(prefix)),
                    "{sch}.{table}.{name} defaults to {got_def:?}, not to a text starting with \
                     {prefix:?}"
                ),
                None => {
                    let want = if def.is_empty() { None } else { Some(def) };
                    ensure!(
                        got_def.as_deref() == want,
                        "{sch}.{table}.{name} defaults to {got_def:?}, not {want:?}"
                    );
                }
            }
            // Finding (B), on the server: the key columns hold the byte-wise collation, so two
            // view names differing only in case stay two views whatever the database was created
            // with. Nothing else inherits a collation, so nothing else has one to name.
            let collation: Option<String> = row.get(5);
            let want_collation = if *table == STATE && (name == "name" || name == "target") {
                Some("C")
            } else {
                None
            };
            ensure!(
                collation.as_deref() == want_collation,
                "{sch}.{table}.{name} collation is {collation:?}, want {want_collation:?}"
            );
        }
        ensure!(
            rows.len() == cols.len(),
            "{sch}.{table} has {} columns, the code declares {}: {}",
            rows.len(),
            cols.len(),
            rows.iter()
                .map(|r| r.get::<_, String>(0))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }

    // The relations: exactly the three tables, the view and the serial's sequence — no stray
    // object left behind by a CREATE that should not have run.
    let rels = client
        .query(
            "SELECT n.nspname, c.relname FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = ANY($1) AND c.relkind IN ('r','v','S')",
            &[&both],
        )
        .await
        .context("the relations of the two schemas")?;
    let want: BTreeSet<(String, String)> = [
        (defs_schema, DEFS),
        (defs_schema, "_lazyview_id_seq"),
        (schema, STATE),
        (schema, STATUS),
        (schema, postgres::OVERVIEW),
    ]
    .into_iter()
    .map(|(s, r)| (s.to_string(), r.to_string()))
    .collect();
    let got: BTreeSet<(String, String)> = rels.iter().map(|r| (r.get(0), r.get(1))).collect();
    ensure!(got == want, "the two schemas hold {got:?}, not {want:?}");

    // The indexes: by name, kind and key, which is how the missing `uq_lazyview_name` shows up.
    let idx = client
        .query(
            "SELECT t.relname, ic.relname, i.indisunique, i.indisprimary, \
                    (SELECT string_agg(a.attname, ',' ORDER BY k.ord) \
                       FROM unnest(i.indkey) WITH ORDINALITY k(at, ord) \
                       JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.at) \
             FROM pg_catalog.pg_index i \
             JOIN pg_catalog.pg_class t ON t.oid = i.indrelid AND t.relkind = 'r' \
             JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace \
             WHERE n.nspname = ANY($1)",
            &[&both],
        )
        .await
        .context("the indexes of the two schemas")?;
    let want_idx: BTreeSet<(String, String, bool, bool, String)> = INDEXES
        .iter()
        .map(|(t, n, u, p, c)| (t.to_string(), n.to_string(), *u, *p, c.to_string()))
        .collect();
    let got_idx: BTreeSet<(String, String, bool, bool, String)> = idx
        .iter()
        .map(|r| {
            (
                r.get(0),
                r.get(1),
                r.get(2),
                r.get(3),
                r.get::<_, Option<String>>(4).unwrap_or_default(),
            )
        })
        .collect();
    ensure!(
        got_idx == want_idx,
        "the indexes are {got_idx:?}, not {want_idx:?}"
    );

    // The view: a view, with the columns the code renders, in that order, reading *this*
    // definitions table — the check whose quoted-name twin was finding (A).
    let view_cols = client
        .query(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
            &[&schema.to_string(), &postgres::OVERVIEW.to_string()],
        )
        .await
        .context("the columns of the overview view")?;
    let got_view: Vec<String> = view_cols.iter().map(|r| r.get::<_, String>(0)).collect();
    ensure!(
        got_view == VIEW_COLUMNS,
        "{}.{} holds {got_view:?}, not {VIEW_COLUMNS:?}",
        qid(schema),
        postgres::OVERVIEW
    );
    let text: Option<String> = client
        .query_opt(
            "SELECT pg_catalog.pg_get_viewdef(c.oid, true) FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'v'",
            &[&schema.to_string(), &postgres::OVERVIEW.to_string()],
        )
        .await
        .context("reading the overview view's text")?
        .and_then(|r| r.get(0));
    let text =
        text.with_context(|| format!("{}.{} is no view", qid(schema), postgres::OVERVIEW))?;
    // Quoting-independent by construction: the server quotes there only where it must, so both
    // sides are compared with their quotes removed instead of one rendering being matched.
    let flattened = text.replace('"', "");
    ensure!(
        flattened.contains(&format!("{defs_schema}.{DEFS}")),
        "the overview does not read {defs_schema}.{DEFS}: {text}"
    );
    Ok(())
}

/// The version of the schema from which `MIGRATIONS[from..]` had not run yet. The view goes
/// first: PostgreSQL refuses to drop a column another object reads, and an install older than the
/// list had no view either — so this is what the earlier install looked like, not a contrivance.
/// Then the columns the list owns, then one core-only row per table: a fresh table proves the
/// `ADD COLUMN` syntax, a table with rows in it proves the backfill.
async fn rewind(client: &Client, schema: &str, defs_schema: &str, from: usize) -> Result<()> {
    client
        .batch_execute(&format!(
            "DROP VIEW IF EXISTS {}.{}",
            qid(schema),
            qid(postgres::OVERVIEW)
        ))
        .await
        .context("dropping the overview view")?;
    for (table, col) in &MIGRATIONS[from..] {
        let sch = table_schema(table, schema, defs_schema);
        client
            .batch_execute(&format!(
                "ALTER TABLE {}.{} DROP COLUMN IF EXISTS {}",
                qid(sch),
                qid(table),
                qid(col)
            ))
            .await
            .with_context(|| {
                format!("dropping {sch}.{table}.{col} to reach the earlier version")
            })?;
    }
    seed_rows(client, schema, defs_schema).await
}

/// One row per table, holding only the columns the core DDL has always had.
async fn seed_rows(client: &Client, schema: &str, defs_schema: &str) -> Result<()> {
    for (table, sch) in [(DEFS, defs_schema), (STATE, schema), (STATUS, schema)] {
        client
            .execute(&format!("DELETE FROM {}.{}", qid(sch), qid(table)), &[])
            .await
            .with_context(|| format!("clearing {sch}.{table}"))?;
    }
    let id: i64 = client
        .query_one(
            &format!(
                "INSERT INTO {}.{} (\"definition\") VALUES ($1) RETURNING \"id\"",
                qid(defs_schema),
                qid(DEFS)
            ),
            &[&"SELECT 1".to_string()],
        )
        .await
        .context("inserting an unnamed definition (the serial must fill id)")?
        .get(0);
    // Two names differing only in case: the key is case-exact, so they are two views — and the
    // insert of the second one is the assertion, because a folded key is a unique violation.
    for name in ["Lz_Case", "lz_case"] {
        client
            .execute(
                &format!(
                    "INSERT INTO {}.{} (\"name\", \"target\", \"definition_id\", \
                            \"definition_hash\", \"mode\", \"state\") VALUES ($1, $2, $3, $4, $5, $6)",
                    qid(schema),
                    qid(STATE)
                ),
                &[
                    &name.to_string(),
                    &"mv_a".to_string(),
                    &id,
                    &"0123456789abcdef".to_string(),
                    &"full".to_string(),
                    &"ok".to_string(),
                ],
            )
            .await
            .with_context(|| format!("inserting the state row of {name}"))?;
    }
    client
        .execute(
            &format!(
                "INSERT INTO {}.{} (\"instance_id\") VALUES ($1)",
                qid(schema),
                qid(STATUS)
            ),
            &[&INSTANCE.to_string()],
        )
        .await
        .context("claiming the status row")?;
    Ok(())
}

/// What the columns the migrations re-added must hold on a row that predates them: a `NOT NULL
/// DEFAULT` column fills the rows that were already there, and a nullable one stays NULL (one
/// that quietly defaulted would change what a reader sees).
async fn check_backfill(client: &Client, schema: &str, defs_schema: &str) -> Result<()> {
    let defs = client
        .query_one(
            &format!(
                "SELECT \"enabled\", \"rebuild\", \"created_at\" IS NOT NULL, \
                        \"updated_at\" IS NOT NULL, \"statements\" IS NULL, \"targets\" IS NULL \
                 FROM {}.{} WHERE \"definition\" = 'SELECT 1'",
                qid(defs_schema),
                qid(DEFS)
            ),
            &[],
        )
        .await
        .context("the definitions row the migrations migrated")?;
    ensure!(defs.get::<_, bool>(0), "enabled was not defaulted to true");
    ensure!(defs.get::<_, i64>(1) == 0, "rebuild was not defaulted to 0");
    ensure!(
        defs.get::<_, bool>(2) && defs.get::<_, bool>(3),
        "created_at/updated_at were not defaulted to now()"
    );
    ensure!(
        defs.get::<_, bool>(4) && defs.get::<_, bool>(5),
        "statements/targets are not NULL on a row that predates them"
    );
    let rows = client
        .query(
            &format!(
                "SELECT \"name\", \"managed\", \"rebuild_served\", \"detail\" IS NULL, \
                        \"route\" IS NULL, \"access\" IS NULL, \"last_error\" IS NULL, \
                        \"failed_indexes\" IS NULL, \"pending_indexes\" IS NULL, \
                        \"built_indexes\" IS NULL, \"carry_indexes\" IS NULL, \
                        \"resume_at\" IS NULL \
                 FROM {}.{} ORDER BY \"name\"",
                qid(schema),
                qid(STATE)
            ),
            &[],
        )
        .await
        .context("the state rows the migrations migrated")?;
    ensure!(
        rows.len() == 2,
        "the state table holds {} of the two rows: a key that folds case keeps only one",
        rows.len()
    );
    const NULLABLE: [&str; 9] = [
        "detail",
        "route",
        "access",
        "last_error",
        "failed_indexes",
        "pending_indexes",
        "built_indexes",
        "carry_indexes",
        "resume_at",
    ];
    for row in &rows {
        let name: String = row.get(0);
        ensure!(
            !row.get::<_, bool>(1),
            "{name}: managed was not defaulted to false"
        );
        ensure!(
            row.get::<_, i64>(2) == 0,
            "{name}: rebuild_served was not defaulted to 0"
        );
        for (i, col) in NULLABLE.iter().enumerate() {
            ensure!(
                row.get::<_, bool>(3 + i),
                "{name}: {col} is not NULL on a row that predates it"
            );
        }
    }
    let status = client
        .query_one(
            &format!(
                "SELECT \"epoch\", \"binlog_cursor\" IS NULL, \"server_identity\" IS NULL \
                 FROM {}.{} WHERE \"instance_id\" = $1",
                qid(schema),
                qid(STATUS)
            ),
            &[&INSTANCE.to_string()],
        )
        .await
        .context("the status row the migrations migrated")?;
    ensure!(
        status.get::<_, i64>(0) == EPOCH,
        "epoch was not defaulted to 0"
    );
    ensure!(
        status.get::<_, bool>(1) && status.get::<_, bool>(2),
        "binlog_cursor/server_identity are not NULL on a row that predates them"
    );
    Ok(())
}

/// What `binlog_cursor` holds for this scenario's row right now.
async fn stored_cursor(client: &Client, schema: &str) -> Result<Option<String>> {
    Ok(client
        .query_opt(
            &format!(
                "SELECT \"binlog_cursor\" FROM {}.{} WHERE \"instance_id\" = $1",
                qid(schema),
                qid(STATUS)
            ),
            &[&INSTANCE.to_string()],
        )
        .await
        .context("reading binlog_cursor back")?
        .and_then(|r| r.get::<_, Option<String>>(0)))
}

/// Writes `text` straight into the column (past the save's guard), for the cases the save
/// itself refuses: the empty text and text that is no LSN must still reach the row, because
/// what decides them is the read.
async fn set_cursor(client: &Client, schema: &str, text: &str) -> Result<()> {
    client
        .execute(
            &format!(
                "UPDATE {}.{} SET \"binlog_cursor\" = $2 WHERE \"instance_id\" = $1",
                qid(schema),
                qid(STATUS)
            ),
            &[&INSTANCE.to_string(), &text.to_string()],
        )
        .await
        .map(|_| ())
        .with_context(|| format!("writing {text:?} into the cursor directly"))
}

/// (3) The cursor is the whole position, stored as text: the save refuses what the family does
/// not speak **before** the server sees it, the column holds byte for byte what was written, the
/// read hands the next start the same bytes, the empty text is no position, and the save is
/// fenced on the epoch, so a takeover writes nothing.
async fn position_round_trip(client: &Client, schema: &str) -> Result<()> {
    // A lower-case LSN: what the server keeps is the canonical rendering, so the round-trip is
    // not an accident of the text this test happened to send.
    let given = "0/1c298628";
    let canonical = cursor_text(0x1C29_8628);
    let saved = postgres::save_position(client, schema, INSTANCE, given, EPOCH)
        .await
        .context("saving an LSN the column can hold")?;
    ensure!(
        saved == canonical,
        "the save returned {saved:?}, not the canonical {canonical:?}"
    );
    ensure!(
        stored_cursor(client, schema).await?.as_deref() == Some(canonical.as_str()),
        "the column does not hold the text the save reported"
    );
    let loaded = postgres::load_position(client, schema, INSTANCE)
        .await
        .context("loading the position the save wrote")?;
    ensure!(
        loaded.as_deref() == Some(canonical.as_str()),
        "load_position handed the next start {loaded:?}, not {canonical:?}"
    );
    // The same two on the road the engine takes: a `Cursor` in, the `Cursor` the row holds out.
    let cursor = Flavor::Postgres
        .parse_cursor(&canonical)
        .context("the canonical text is a cursor")?;
    let epoch = u64::try_from(EPOCH)?;
    // Failover finding E: the save also reports where this server's WAL stood once it was
    // committed (the read-back's `pg_current_wal_lsn()`), which is past a position read before it,
    // since the save is itself WAL. The engine holds the slot's ack until the stream reads that far.
    let before: String = client
        .query_one("SELECT pg_catalog.pg_current_wal_lsn()::text", &[])
        .await?
        .try_get(0)?;
    let before = lazyview::pgsrc::slot::parse_cursor(&before)?;
    let (saved, wal) =
        meta::save_position_at(arm(client, schema), INSTANCE, &cursor, epoch).await?;
    let wal = wal.context("a PostgreSQL store's save reports its WAL position")?;
    ensure!(
        wal > before,
        "the save reported WAL position {} — not past {}, read before the save",
        cursor_text(wal),
        cursor_text(before)
    );
    let loaded = meta::load_position(arm(client, schema), INSTANCE, Flavor::Postgres).await?;
    ensure!(
        saved == cursor && loaded.as_ref() == Some(&cursor),
        "the dispatched pair answered {saved} and {loaded:?}, not {cursor}"
    );
    // The other family's coordinate never reaches the server, and the row keeps what it held.
    // The refusal is read as the whole chain (`{:#}`): the guard's own words are the cause, and
    // `to_string` would show only the context wrapped around it.
    let refused = postgres::save_position(client, schema, INSTANCE, "binlog.000003:4", EPOCH)
        .await
        .err()
        .context("a MySQL file:pos cursor was accepted by a PostgreSQL source's save")?;
    let refused = format!("{refused:#}");
    ensure!(
        refused.contains("binlog coordinate"),
        "the refusal of a binlog coordinate reads: {refused}"
    );
    ensure!(
        refused.contains("MySQL"),
        "the refusal should say whose coordinate it is: {refused}"
    );
    ensure!(
        stored_cursor(client, schema).await?.as_deref() == Some(canonical.as_str()),
        "the refused save changed the row"
    );
    // The fence: another instance's epoch means this one stops, and writes nothing.
    let taken = postgres::save_position(client, schema, INSTANCE, "0/2A", EPOCH + 1)
        .await
        .err()
        .context("a save on a stale epoch was accepted")?;
    let taken = format!("{taken:#}");
    ensure!(
        taken.contains("took over"),
        "the refusal of a stale epoch reads: {taken}"
    );
    ensure!(
        stored_cursor(client, schema).await?.as_deref() == Some(canonical.as_str()),
        "the fenced save changed the row"
    );
    // A claimed row that never saved is no position, and text that is not one is an error, never
    // a fresh start (the rule that keeps a broken row from being rebuilt over).
    set_cursor(client, schema, "").await?;
    ensure!(
        postgres::load_position(client, schema, INSTANCE)
            .await?
            .is_none(),
        "an empty cursor was read as a position"
    );
    set_cursor(client, schema, "nonsense").await?;
    ensure!(
        postgres::load_position(client, schema, INSTANCE)
            .await
            .err()
            .is_some(),
        "text that is no LSN was read as a position"
    );
    set_cursor(client, schema, canonical.as_str()).await?;
    ensure!(
        postgres::load_position(client, schema, INSTANCE)
            .await?
            .as_deref()
            == Some(canonical.as_str()),
        "the cursor did not come back after being restored"
    );
    Ok(())
}

/// (4)'s second half, the half the watermark cannot see: the same run as an account that holds no
/// DDL rights at all. `SET ROLE` leaves the objects owned by the harness's account, so a
/// `CREATE TABLE` or `CREATE INDEX` in either schema is refused — and `own_ddl` turns that
/// refusal into `SetupRequired`, so a start that reached for DDL it did not need fails here
/// rather than shrugging it off. (`CREATE OR REPLACE VIEW` is the one statement the start treats
/// as non-fatal, by design: that is the watermark's to catch, and finding (A) is its proof.) The
/// rule #666 kept, from the other side of the grant table: a run with nothing to migrate asks
/// for nothing.
async fn ensure_asks_no_privilege(client: &Client, schema: &str, defs_schema: &str) -> Result<()> {
    // Named after this scenario's database, so a run that dies before the drop leaves an inert
    // NOLOGIN role behind rather than one the next run trips over.
    let role = format!("lv_ro_{}", schema);
    client
        .execute(&format!("CREATE ROLE {} NOLOGIN", qid(&role)), &[])
        .await
        .with_context(|| format!("CREATE ROLE {role}"))?;
    for sch in [schema, defs_schema] {
        client
            .execute(
                &format!("GRANT USAGE ON SCHEMA {} TO {}", qid(sch), qid(&role)),
                &[],
            )
            .await
            .with_context(|| format!("granting USAGE on {sch} to {role}"))?;
        client
            .execute(
                &format!(
                    "GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}",
                    qid(sch),
                    qid(&role)
                ),
                &[],
            )
            .await
            .with_context(|| format!("granting SELECT in {sch} to {role}"))?;
    }
    client
        .batch_execute(&format!("SET ROLE {}", qid(&role)))
        .await
        .with_context(|| format!("SET ROLE {role}"))?;
    let ran = meta::ensure(arm(client, schema), schema, defs_schema).await;
    // Back to the owner either way: the role goes next, and it cannot go while the session still
    // wears it as its current role.
    let reset = client.batch_execute("RESET ROLE").await;
    ran.with_context(|| format!("ensure as the read-only role {role}: it asked for a privilege"))?;
    reset.with_context(|| format!("RESET ROLE after the {role} run"))?;
    // The grants go before the role: the server refuses to drop a role objects still carry
    // privileges for, and `DROP OWNED BY` is the statement that takes both the grants and any
    // object the role itself made (it made none — it could not) out of the way in this database.
    client
        .execute(&format!("DROP OWNED BY {}", qid(&role)), &[])
        .await
        .with_context(|| format!("revoke {role}'s grants before dropping it"))?;
    client
        .execute(&format!("DROP ROLE IF EXISTS {}", qid(&role)), &[])
        .await
        .with_context(|| format!("DROP ROLE {role}"))?;
    Ok(())
}

/// The `SetupRequired` list of a refused operations run.
async fn report(
    client: &Client,
    schema: &str,
    defs_schema: &str,
    why: &str,
) -> Result<Vec<String>> {
    let err = meta::verify(arm(client, schema), schema, defs_schema)
        .await
        .err()
        .with_context(|| format!("verify accepted a schema it must refuse: {why}"))?;
    Ok(err
        .downcast_ref::<SetupRequired>()
        .with_context(|| format!("verify refused with an error that is not SetupRequired: {why}"))?
        .0
        .clone())
}

/// Finding (C), on the server: one absent column is one line. `rebuild` goes, and `verify` names
/// it once and as the missing thing it is; `rebuild` comes back narrow, and `verify` names the
/// counter once and as the widening it is; `rebuild` comes back whole, and the operations run is
/// clean.
async fn verify_names_the_counter_once(
    client: &Client,
    schema: &str,
    defs_schema: &str,
) -> Result<()> {
    let defs = format!("{}.{}", qid(defs_schema), qid(DEFS));
    client
        .batch_execute(&format!("ALTER TABLE {defs} DROP COLUMN \"rebuild\""))
        .await
        .context("dropping rebuild")?;
    let missing = report(client, schema, defs_schema, "no rebuild column").await?;
    let named: Vec<&String> = missing.iter().filter(|m| m.contains("rebuild")).collect();
    ensure!(
        named.len() == 1,
        "one absent column is reported as {} lines: {missing:?}",
        named.len()
    );
    ensure!(
        named[0].contains("is missing"),
        "an absent column must be reported as missing, not as a counter to widen: {named:?}"
    );
    client
        .batch_execute(&format!(
            "ALTER TABLE {defs} ADD COLUMN \"rebuild\" BIGINT NOT NULL DEFAULT 0"
        ))
        .await
        .context("restoring rebuild")?;
    client
        .batch_execute(&format!(
            "ALTER TABLE {defs} ALTER COLUMN \"rebuild\" TYPE INT"
        ))
        .await
        .context("narrowing rebuild to the counter of an early install")?;
    let narrow = report(client, schema, defs_schema, "a narrow rebuild").await?;
    let named: Vec<&String> = narrow.iter().filter(|m| m.contains("rebuild")).collect();
    ensure!(
        named.len() == 1 && named[0].contains("not a counter yet"),
        "a narrow counter must be reported once, as the widening it is: {narrow:?}"
    );
    client
        .batch_execute(&format!(
            "ALTER TABLE {defs} ALTER COLUMN \"rebuild\" TYPE BIGINT, \
             ALTER COLUMN \"rebuild\" SET DEFAULT 0"
        ))
        .await
        .context("widening rebuild back to the counter")?;
    meta::verify(arm(client, schema), schema, defs_schema)
        .await
        .context("verify after rebuild came back whole")?;
    Ok(())
}

/// (4)'s third half, the guard's `search_path` lesson from #668 (lv-super's addendum D): every
/// catalog reference `ensure` makes names `pg_catalog`, so an object that shadows a catalog name
/// cannot redirect an answer. The case builds a schema holding empty stand-ins of `pg_class`,
/// `pg_namespace`, `pg_depend`, `pg_rewrite` and `pg_indexes` — the five the module reads — plus a
/// lying `pg_get_viewdef` and `to_regclass`, puts it FIRST on the search path with `pg_catalog`
/// listed after it (the one ordering where an unqualified name would resolve to the stand-in), and
/// runs the same start again. A redirected read answers one of two ways, and both are caught here:
/// it finds nothing where the catalog has rows, so the start concludes a piece is missing and
/// writes DDL — which the watermark sees move, and which is the very `CREATE OR REPLACE VIEW`
/// finding (A) was about — or the start stops on the missing table the lying `to_regclass` reports.
async fn search_path_changes_nothing(
    client: &Client,
    schema: &str,
    defs_schema: &str,
) -> Result<()> {
    let shadow = format!("lv_shadow_{}", schema);
    let sq = qid(&shadow);
    client
        .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {sq}"))
        .await
        .with_context(|| format!("CREATE SCHEMA {shadow}"))?;
    // The stand-ins carry only the columns the module's catalog reads name, with the same types
    // the catalog gives them (`LIKE pg_catalog.pg_attribute` is not an option: its
    // `attmissingval` is an `anyarray`, and a pseudo-type cannot be a table column). Empty is
    // enough: an unqualified read that should have found the view, the dependency or the index
    // finds nothing there, and the start answers by reaching for DDL — which the watermark below
    // measures and the read-only leg would refuse outright.
    for (rel, columns) in [
        (
            "pg_class",
            "oid oid, relname text, relnamespace oid, relkind text",
        ),
        ("pg_namespace", "oid oid, nspname text"),
        (
            "pg_depend",
            "classid oid, objid oid, refclassid oid, refobjid oid",
        ),
        ("pg_rewrite", "oid oid, ev_class oid"),
        (
            "pg_indexes",
            "schemaname text, tablename text, indexname text",
        ),
    ] {
        client
            .execute(
                &format!("CREATE TABLE {sq}.{} ({})", qid(rel), columns),
                &[],
            )
            .await
            .with_context(|| format!("the shadowing stand-in for {rel}"))?;
    }
    // The two functions `ensure` calls by name. Both would be found before `pg_catalog`'s under
    // this search path if the calls were unqualified — a viewdef with nothing in it says "not the
    // current rendering", and a `to_regclass` that finds nothing says "no table to migrate".
    client
        .batch_execute(&format!(
            "CREATE FUNCTION {sq}.pg_get_viewdef(oid, boolean) RETURNS text AS $$ \
             SELECT 'CREATE VIEW nothing'::pg_catalog.text $$ LANGUAGE sql;\
             CREATE FUNCTION {sq}.to_regclass(text) RETURNS pg_catalog.regclass AS $$ \
             SELECT NULL::pg_catalog.regclass $$ LANGUAGE sql;"
        ))
        .await
        .with_context(|| format!("the shadowing {shadow}.pg_get_viewdef / to_regclass"))?;
    let before = watermark(client, schema, defs_schema)
        .await
        .context("the catalog before the shadowed run")?;
    let had: String = client
        .query_one("SELECT pg_catalog.current_setting('search_path')", &[])
        .await
        .context("reading this session's search_path")?
        .get(0);
    client
        .batch_execute(&format!("SET search_path = {sq}, pg_catalog, public"))
        .await
        .with_context(|| format!("SET search_path = {shadow}, pg_catalog, public"))?;
    let ensured = meta::ensure(arm(client, schema), schema, defs_schema).await;
    let checked = meta::verify(arm(client, schema), schema, defs_schema).await;
    // The session's own path goes back by value, not by `RESET`: the harness connection set it
    // itself (`SET search_path TO <schema>`), and `RESET` would hand the session the server's
    // default instead of what it had.
    let restored = client
        .execute(
            "SELECT pg_catalog.set_config('search_path', $1, false)",
            &[&had],
        )
        .await
        .with_context(|| format!("restoring the session's search_path ({had:?})"));
    ensured.with_context(|| format!("ensure under the shadowed search path ({shadow})"))?;
    checked.with_context(|| format!("verify under the shadowed search path ({shadow})"))?;
    // Reported after the start's own answer: the shadowed run is what this leg is about, and a
    // failure to put the path back must not hide it.
    restored
        .with_context(|| format!("the {shadow} run left the session without its search_path"))?;
    let after = watermark(client, schema, defs_schema)
        .await
        .context("the catalog after the shadowed run")?;
    ensure!(
        before == after,
        "a start under a shadowed search_path wrote DDL.\n  only after the run:{}\n  only before \
         it:{}",
        list_diff(&after, &before),
        list_diff(&before, &after)
    );
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {sq} CASCADE"))
        .await
        .with_context(|| format!("DROP SCHEMA {shadow}"))?;
    Ok(())
}

/// The logical shape of both schemas (see [`SHAPE_SQL`]).
async fn shape(client: &Client, schema: &str, defs_schema: &str) -> Result<BTreeSet<String>> {
    read_set(client, SHAPE_SQL, schema, defs_schema).await
}

/// The physical state of both schemas (see [`WATERMARK_SQL`]).
async fn watermark(client: &Client, schema: &str, defs_schema: &str) -> Result<BTreeSet<String>> {
    read_set(client, WATERMARK_SQL, schema, defs_schema).await
}

/// Reads one of the two catalog queries as a set of lines.
///
/// The read pins its own `search_path` and rolls it straight back: `pg_get_viewdef` prints a
/// relation unqualified when it is visible on the session's path, so the *same* stored rule
/// renders two different ways, and a rendering difference is not DDL (the servers said so when
/// the shadow leg's `RESET search_path` dropped the harness's own `SET search_path TO <schema>`
/// between the two snapshots, and the state table's schema appeared in the deparse). Pinning the
/// read keeps the comparison a statement about the catalog; `SET LOCAL` inside a transaction that
/// is rolled back leaves the session's path exactly as the harness set it.
async fn read_set(
    client: &Client,
    sql: &str,
    schema: &str,
    defs_schema: &str,
) -> Result<BTreeSet<String>> {
    client
        .batch_execute("BEGIN")
        .await
        .context("opening the catalog read's transaction")?;
    client
        .batch_execute("SET LOCAL search_path = pg_catalog")
        .await
        .context("pinning the catalog read's search_path")?;
    let read = client
        .query(sql, &[&vec![schema.to_string(), defs_schema.to_string()]])
        .await;
    // Rolled back whatever the read cost: this is the harness's own connection, and the legs
    // after this one expect the session's path back.
    client
        .batch_execute("ROLLBACK")
        .await
        .context("closing the catalog read's transaction")?;
    let rows = read.context("reading the catalog")?;
    Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
}

/// The lines `a` has and `b` does not, bounded so that a wholesale difference stays readable.
fn list_diff(a: &BTreeSet<String>, b: &BTreeSet<String>) -> String {
    let only: Vec<&String> = a.difference(b).collect();
    let shown = only.len().min(20);
    let mut out = String::new();
    for line in only.iter().take(shown) {
        out.push_str("\n    ");
        out.push_str(line);
    }
    if only.len() > shown {
        out.push_str(&format!("\n    … and {} more", only.len() - shown));
    }
    out
}
