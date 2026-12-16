//! The PostgreSQL-source harness itself (issue #57, PR S5a): the self-tests that make
//! `tests/common/pgsrc.rs` a harness rather than a set of promises.
//!
//! A harness is the thing every later suite trusts, so what these seven tests falsify is the
//! harness's own claims, asked of the SERVER — never against the module's own constants:
//!
//! - **the capability descriptor is the server's answer.** `pgsrc_harness_descriptor_matches_the_server`
//!   asks each endpoint the same four questions through different statements than the probe uses
//!   (`SHOW`, `pg_type` row by row, a publication this test makes itself), so a descriptor that
//!   merely repeated a compose file's settings or a flavor label is caught. This is the "+1" the
//!   plan's S5a row asks for ("the capability descriptor matches `SHOW wal_level`"), and it is also
//!   the guard against the class of bug #57's acceptance names: a capability decided by a version.
//! - **the slot really is created, and really is gone afterwards.**
//!   `pgsrc_harness_slot_is_created_and_dropped` reads `pg_catalog.pg_replication_slots` before and
//!   after teardown: a harness that leaked one slot per test onto a server the whole grid shares
//!   would pin WAL for the next run, and nothing else in the tree would say so.
//! - **the schema really is left clean**: `pgsrc_harness_teardown_leaves_the_schema_clean` writes
//!   rows first (an empty leftover is easy to leave) and then asks the catalog for the schema, its
//!   relations, its publication and its slot — four objects in four namespaces, one teardown.
//! - **`REPLICA IDENTITY FULL` really is on every table**
//!   (`pgsrc_harness_trio_carries_the_full_old_image`), read back from `pg_class.relreplident`
//!   rather than believed from the DDL — that identity is what makes a `U`/`D` record carry the old
//!   row, and a table left at `d` would leave every later suite reading a stream that cannot answer
//!   for its own deletions.
//! - **the corpus really writes the trio**, and the generator's bookkeeping really matches the
//!   server (`pgsrc_harness_run_batches_writes_the_neutral_trio`). That equality is also what pins
//!   the two `ON DELETE CASCADE`s — the cascade rows are exactly the ones a generator that forgets
//!   them gets wrong — and the same test pins the MySQL and PostgreSQL spellings of the trio have
//!   not drifted apart, which is the day one view set stops meaning the same thing on both sides.
//! - **the oracle reads a PostgreSQL source** (`pgsrc_harness_oracle_view_reads_the_trio`): the
//!   view is created there, read there, and compared with what the same rows group to in Rust.
//! - **a case that FAILS leaves nothing behind**
//!   (`pgsrc_harness_a_failed_case_leaves_nothing_behind`): the one test here that panics on purpose,
//!   because every promise above is worth nothing on the run that goes red — an assertion is a
//!   `panic!`, so a test that cleans up after its asserts cleans up only when it passes. The case
//!   runs inside [`common::pgsrc::with_fixture`], which holds the object names outside the case, so
//!   the schema, the publication and the slot are gone before the panic is resumed; this test proves
//!   the panic still arrives AND that the server then holds none of the four.
//!
//! The two corpus tests run through [`common::pgsrc::scenario_pg`], so they are also the wiring
//! proof of that entry point: one run per PostgreSQL entry, side by side, a failure named with its
//! flavor. Each prints the descriptor of the server it ran on — which libtest shows on a red run, and
//! on a green one only under `--nocapture`, the same way it treats a `println!` anywhere else. Every
//! test SKIPs when the source list is empty, which is why
//! `scripts/pgsrc-legs.d/24-harness-selftest.sh` pins `LAZYVIEW_TEST_REQUIRE_PG=1` and
//! `LAZYVIEW_TEST_STRICT=pgsrc_` — there, a skip is red.

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, bail, Context, Result};
use common::benchwork;
use common::oracle::{self, ViewSpec};
use common::pg::qid;
use common::pgsrc::{self, Fixture, Source};
use common::workload::{NeutralRun, NEUTRAL_COLUMNS, NEUTRAL_TABLES};
use lazyview::pgsrc::slot::slot_name;
use tokio_postgres::Client;

// ---------------------------------------------------------------------------------------------
// 1. The descriptor is what the server says
// ---------------------------------------------------------------------------------------------

/// The +1 of the plan's S5a row: the capability descriptor compared with the server's own words,
/// each capability read through a statement the probe does not use.
#[tokio::test]
async fn pgsrc_harness_descriptor_matches_the_server() {
    const TEST: &str = "pgsrc_harness_descriptor_matches_the_server";
    let Some(sources) = pgsrc::servers_or_skip(TEST).await else {
        return;
    };
    for src in sources {
        let c = src
            .client()
            .await
            .with_context(|| format!("[{}] session for the descriptor's cross-check", src.flavor))
            .unwrap();

        // `wal_level`: the operator's own spelling of the question. The probe answers it from
        // `pg_catalog.pg_settings`; SHOW is a different statement, so the equality is not a
        // tautology — and this is the premise every live pgsrc leg rests on, since a source that
        // answers `replica` streams nothing at all.
        let shown = show(&c, "wal_level").await.unwrap();
        assert_eq!(
            shown, src.wal_level,
            "[{}] the descriptor's wal_level ({}) is not what SHOW answers ({})",
            src.flavor, src.wal_level, shown
        );
        assert_eq!(
            shown, "logical",
            "[{}] a PostgreSQL SOURCE needs wal_level = logical (the pre-flight of \
             src/pgsrc/preflight.rs refuses anything else, and the grid's own service boots \
             -c wal_level=logical), so this is the premise rotting, not the test",
            src.flavor
        );

        // The major: `SHOW server_version` is the human string ("17.2", "18.4"), the descriptor's
        // is `server_version_num / 10000` — two roads the probe never walks.
        let version = show(&c, "server_version").await.unwrap();
        let printed_major: u32 = version
            .split(|ch: char| !ch.is_ascii_digit())
            .next()
            .and_then(|s| s.parse().ok())
            .with_context(|| {
                format!(
                    "[{}] server_version {version:?} starts with no number",
                    src.flavor
                )
            })
            .unwrap();
        assert_eq!(
            printed_major, src.major,
            "[{}] the descriptor's major {} is not what server_version {version:?} prints",
            src.flavor, src.major
        );
        assert_eq!(
            src.version_num / 10000,
            src.major,
            "[{}] major must be server_version_num / 10000 (server_version_num {})",
            src.flavor,
            src.version_num
        );
        assert!(
            src.major >= lazyview::pgsrc::transport::MIN_SOURCE_MAJOR,
            "[{}] major {} is below the source floor ({}): the transport refuses this server at \
             connect, so it does not belong in a source list",
            src.flavor,
            src.major,
            lazyview::pgsrc::transport::MIN_SOURCE_MAJOR
        );

        // `has_toast`: the catalog's `typstorage`, asked here row by row, so the descriptor's
        // one-word answer is compared with the list it was decided from.
        let rows = c
            .query(TYPSTORAGE_SQL, &[])
            .await
            .context("the cross-check's own typstorage read")
            .unwrap();
        let mut storage = BTreeMap::new();
        for row in &rows {
            let name: Option<String> = row
                .try_get(0)
                .context("pg_type.typname::text (name cast to text, NOT NULL)")
                .unwrap();
            let cls: Option<String> = row
                .try_get(1)
                .context("pg_type.typstorage::text (\"char\" cast to text, NOT NULL)")
                .unwrap();
            if let (Some(n), Some(v)) = (name, cls) {
                storage.insert(n, v);
            }
        }
        for ty in ["text", "varchar", "bytea"] {
            let cls = storage
                .get(ty)
                .with_context(|| format!("[{}] no pg_type row for {ty}", src.flavor))
                .unwrap();
            let toastable = cls == "x" || cls == "e";
            assert_eq!(
                toastable, src.has_toast,
                "[{}] {ty} reports typstorage {cls:?} (toastable: {toastable}) but the descriptor \
                 says has_toast = {}",
                src.flavor, src.has_toast
            );
        }

        // `publication_truncate`: the descriptor came from a publication the probe made; this test
        // makes its own with the same options and asks the catalog about THAT one.
        let own = format!("lvpub_selftest_{:08x}", rand::random::<u32>());
        c.batch_execute(&format!(
            "CREATE PUBLICATION {} WITH (publish = 'insert,update,delete,truncate')",
            qid(&own)
        ))
        .await
        .with_context(|| format!("[{}] the cross-check's own publication", src.flavor))
        .unwrap();
        let read = pub_truncates(&c, &own).await;
        let dropped = c
            .batch_execute(&format!("DROP PUBLICATION IF EXISTS {}", qid(&own)))
            .await;
        let truncates = read
            .with_context(|| format!("[{}] reading the cross-check's publication", src.flavor))
            .unwrap();
        dropped
            .with_context(|| format!("[{}] dropping the cross-check's publication", src.flavor))
            .unwrap();
        assert_eq!(
            truncates, src.publication_truncate,
            "[{}] a publication of this server with publish='…,truncate' answers pubtruncate \
             {truncates} but the descriptor says {}",
            src.flavor, src.publication_truncate
        );
        assert!(
            truncates,
            "[{}] this server does not publish TRUNCATE at all, so check_publication of \
             src/pgsrc/preflight.rs would refuse every fixture's publication: the service is too \
             old to be a source",
            src.flavor
        );

        println!("[{}/selftest] {}", src.flavor, src.describe());
        drop(c);
    }
}

/// `SHOW <setting>`, as the operator types it: one text cell (`ExecShow` selects the setting's
/// `text` column, which is why `Option<String>` is the exact type of the answer here).
async fn show(client: &Client, setting: &str) -> Result<String> {
    let sql = format!("SHOW {setting}");
    let row = client
        .query_one(sql.as_str(), &[])
        .await
        .with_context(|| format!("SHOW {setting}"))?;
    let value: Option<String> = row
        .try_get(0)
        .with_context(|| format!("SHOW {setting}'s single column (text, NOT NULL)"))?;
    value.ok_or_else(|| anyhow!("SHOW {setting} answered NULL"))
}

const TYPSTORAGE_SQL: &str = "SELECT t.typname::text, t.typstorage::text \
                                FROM pg_catalog.pg_type t \
                               WHERE t.typname IN ('text', 'varchar', 'bytea')";

/// `pubtruncate` of one publication, read by the test. The statement is the harness's own on
/// purpose: the point is that both readers get the same catalog answer for the same object.
async fn pub_truncates(client: &Client, publication: &str) -> Result<bool> {
    let row = client
        .query_opt(
            "SELECT pubtruncate FROM pg_catalog.pg_publication WHERE pubname = $1::text",
            &[&publication.to_string()],
        )
        .await
        .with_context(|| format!("reading {publication} from pg_catalog.pg_publication"))?
        .ok_or_else(|| anyhow!("{publication} is not in pg_catalog.pg_publication"))?;
    let truncates: Option<bool> = row
        .try_get(0)
        .context("pg_publication.pubtruncate (bool, NOT NULL for a publication that exists)")?;
    truncates.ok_or_else(|| anyhow!("pg_publication.pubtruncate answered NULL"))
}

// ---------------------------------------------------------------------------------------------
// 2. The trio, and the identity every row of it needs
// ---------------------------------------------------------------------------------------------

/// The fixture's schema holds exactly the neutral trio, with exactly the columns the corpus and the
/// views read, and every table of it carries the whole old row.
#[tokio::test]
async fn pgsrc_harness_trio_carries_the_full_old_image() {
    const TEST: &str = "pgsrc_harness_trio_carries_the_full_old_image";
    let Some(sources) = pgsrc::servers_or_skip(TEST).await else {
        return;
    };
    for src in sources {
        // The case runs inside `with_fixture`, so every assert below may panic and the schema, the
        // publication and the slot still go away — and S5b's five suites are built on this same
        // entry point, which is the other reason it lives in the harness and not in this file.
        let body_src = src.clone();
        pgsrc::with_fixture(&src, "trio", move |fx| trio_on_one_source(body_src, fx))
            .await
            .unwrap();
    }
}

/// The trio half of [`pgsrc_harness_trio_carries_the_full_old_image`], on one source's fixture.
async fn trio_on_one_source(src: Source, fx: Fixture) -> Result<()> {
    let tables = fx.tables().await.unwrap();
    assert_eq!(
        tables, NEUTRAL_TABLES,
        "[{}] {} holds {tables:?}, expected the neutral trio {NEUTRAL_TABLES:?}",
        src.flavor, fx.schema
    );

    // The PostgreSQL side of the trio, column by column, against the list the corpus writes
    // from — the generator and the DDL have to name the same columns, in order.
    for (table, cols) in NEUTRAL_COLUMNS {
        let read = pgsrc::columns(fx.client(), &fx.schema, table)
            .await
            .with_context(|| format!("[{}] the columns of {}.{}", src.flavor, fx.schema, table))
            .unwrap();
        let names: Vec<String> = read.iter().map(|c| c.name.clone()).collect();
        assert_eq!(
            names,
            cols.to_vec(),
            "[{}] {}.{} has columns {names:?}, the corpus writes {cols:?}",
            src.flavor,
            fx.schema,
            table
        );
    }

    // The drift pin of the two spellings: every column the corpus writes has to be in the
    // MySQL DDL of the same table too, or the two families' "neutral trio" have quietly become
    // two schemas — and a view set that runs on one stops meaning anything on the other.
    let mysql = benchwork::ddl();
    for (table, cols) in NEUTRAL_COLUMNS {
        let ddl = mysql
            .iter()
            .find(|d| d.contains(&format!("CREATE TABLE {table} (")))
            .with_context(|| format!("benchwork's MySQL DDL has no {table}"))
            .unwrap();
        for col in cols {
            // A WORD boundary, not the substring `" {col} "`: the first column of a table is
            // preceded by `(` in this DDL text, so a substring test would miss exactly the one
            // column every view's `WHERE id IN (…)` needs — and a pin that always passes on the
            // column most likely to be renamed is worse than no pin.
            let named = ddl
                .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .any(|w| w == *col);
            assert!(
                named,
                "{table}.{col} is in the PostgreSQL trio and in the corpus, but not a column of \
                     benchwork's MySQL DDL of {table}: {ddl}"
            );
        }
    }

    // The identity, from the server: `f` is the whole old row. Asked of every table the schema
    // holds, which is how "on every created table" is checked instead of asserted.
    let identities = fx.replica_identities().await.unwrap();
    let named: Vec<String> = identities.keys().cloned().collect();
    assert_eq!(
        named, NEUTRAL_TABLES,
        "[{}] relreplident answers for {named:?}; the fixture created {NEUTRAL_TABLES:?}",
        src.flavor
    );
    for (table, ident) in &identities {
        assert_eq!(
            ident, "f",
            "[{}] {}.{} has relreplident {ident:?}, not 'f' (FULL): its UPDATE and DELETE \
                 records carry the key alone, so a feed on this stream cannot answer for the old \
                 row (D2.6, and the refusal in src/pgsrc/preflight.rs)",
            src.flavor, fx.schema, table
        );
    }

    // And the publication covers the trio, as the server sees it rather than as the fixture
    // believes it.
    let reader = fx.fresh_client().await.unwrap();
    let published = published_tables(&reader, &fx.publication)
        .await
        .with_context(|| format!("[{}] who {} publishes", src.flavor, fx.publication))
        .unwrap();
    drop(reader);
    assert_eq!(
        published,
        NEUTRAL_TABLES
            .iter()
            .map(|t| format!("{}.{}", fx.schema, t))
            .collect::<Vec<String>>(),
        "[{}] the publication covers {published:?}, expected the trio of {}",
        src.flavor,
        fx.schema
    );
    Ok(())
}

/// The tables one publication covers, as `pg_catalog.pg_publication_tables` names them.
async fn published_tables(client: &Client, publication: &str) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT schemaname::text, tablename::text FROM pg_catalog.pg_publication_tables \
              WHERE pubname = $1::text ORDER BY schemaname::text, tablename::text",
            &[&publication.to_string()],
        )
        .await
        .context("reading pg_publication_tables")?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let schema: Option<String> = row
            .try_get(0)
            .context("pg_publication_tables.schemaname::text (name cast, NOT NULL)")?;
        let table: Option<String> = row
            .try_get(1)
            .context("pg_publication_tables.tablename::text (name cast, NOT NULL)")?;
        let (Some(s), Some(t)) = (schema, table) else {
            bail!("pg_publication_tables answered a NULL name for {publication}");
        };
        out.push(format!("{s}.{t}"));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// 3. The slot: created, ours, and gone
// ---------------------------------------------------------------------------------------------

/// The fixture's slot exists while the fixture lives, is a slot of OUR kind in OUR database, and is
/// not there after teardown — the "+1"s of the plan's S5a row ("the slot is created and dropped"),
/// read from the server's own catalog rather than from the fixture's return value.
#[tokio::test]
async fn pgsrc_harness_slot_is_created_and_dropped() {
    const TEST: &str = "pgsrc_harness_slot_is_created_and_dropped";
    let Some(sources) = pgsrc::servers_or_skip(TEST).await else {
        return;
    };
    for src in sources {
        // This is one of the two tests that drives `Fixture::create` and `Fixture::teardown` by
        // hand rather than through [`pgsrc::with_fixture`]: the claim under test IS those two calls,
        // so a helper cannot stand between them. What it does keep from the helper is the order —
        // everything the server says is COLLECTED first, the teardown runs, and only then does a
        // single `assert!` fire. A red must not be the reason the next leg finds our slot still
        // pinning WAL on a server the whole grid shares.
        let fx = Fixture::create(&src, "slot").await.unwrap();
        let (slot, instance) = (fx.slot.clone(), fx.instance.clone());
        let here = current_database(&src).await.unwrap();
        let while_alive = slot_row(&src, &slot).await.unwrap();
        let gone = fx.teardown().await;
        let after = slot_row(&src, &slot).await.unwrap();

        // The name is never invented by the harness: it is the product's own rule over the run's id.
        assert_eq!(
            slot,
            slot_name(&instance),
            "[{}] the fixture's slot must be slot_name of its instance id ({instance})",
            src.flavor
        );
        if let Err(e) = gone {
            panic!("[{}] the fixture's teardown failed: {e:#}", src.flavor);
        }
        let (plugin, kind, database, active) = while_alive.unwrap_or_else(|| {
            panic!(
                "[{}] the fixture's slot {slot} is not in pg_catalog.pg_replication_slots: the \
                 fixture's Slot::create returned, so either that statement or this read is wrong",
                src.flavor
            )
        });
        assert_eq!(
            (plugin.as_str(), kind.as_str()),
            ("pgoutput", "logical"),
            "[{}] the harness slot is {kind} / {plugin}: the reader streams pgoutput logical only",
            src.flavor
        );
        assert_eq!(
            database, here,
            "[{}] the harness slot belongs to database {database:?}, this run's source database is \
             {here:?}: a slot belongs to one database, so a row from another is never ours",
            src.flavor
        );
        assert!(
            !active,
            "[{}] the harness slot is active before any stream attached to it",
            src.flavor
        );
        assert!(
            after.is_none(),
            "[{}] the slot {slot} is still in pg_replication_slots after teardown: it would pin \
             WAL on a server the whole grid shares",
            src.flavor
        );
    }
}

/// One slot's `(plugin, slot_type, database, active)`, or `None` when the server has no such row.
async fn slot_row(src: &Source, slot: &str) -> Result<Option<(String, String, String, bool)>> {
    let c = src.client().await?;
    let row = c
        .query_opt(
            "SELECT plugin::text, slot_type::text, database::text, active \
               FROM pg_catalog.pg_replication_slots WHERE slot_name = $1::text",
            &[&slot.to_string()],
        )
        .await
        .with_context(|| format!("reading {slot} from pg_replication_slots"))?;
    let Some(row) = row else { return Ok(None) };
    let plugin: Option<String> = row
        .try_get(0)
        .context("pg_replication_slots.plugin::text (name cast, NULL for a physical slot)")?;
    let kind: Option<String> = row
        .try_get(1)
        .context("pg_replication_slots.slot_type::text (text, NOT NULL)")?;
    let database: Option<String> = row
        .try_get(2)
        .context("pg_replication_slots.database::text (name cast, NULL for a physical slot)")?;
    let active: bool = row
        .try_get(3)
        .context("pg_replication_slots.active (bool, NOT NULL)")?;
    let (Some(plugin), Some(kind), Some(database)) = (plugin, kind, database) else {
        bail!("the slot {slot} answered a NULL plugin/kind/database: not a logical slot at all");
    };
    Ok(Some((plugin, kind, database, active)))
}

async fn current_database(src: &Source) -> Result<String> {
    let c = src.client().await?;
    let row = c
        .query_one("SELECT pg_catalog.current_database()::text", &[])
        .await
        .context("reading current_database()")?;
    let name: Option<String> = row
        .try_get(0)
        .context("pg_catalog.current_database()::text (name cast, NOT NULL)")?;
    name.ok_or_else(|| anyhow!("current_database() answered NULL"))
}

// ---------------------------------------------------------------------------------------------
// 4. Teardown leaves nothing behind
// ---------------------------------------------------------------------------------------------

/// Writes rows first — an empty schema is easy to leave, a schema holding a corpus is what makes
/// the teardown a claim — and then asks the catalog, one statement per object, for the schema, its
/// relations, its publication and its slot. Four namespaces, four answers of "not there".
#[tokio::test]
async fn pgsrc_harness_teardown_leaves_the_schema_clean() {
    const TEST: &str = "pgsrc_harness_teardown_leaves_the_schema_clean";
    let Some(sources) = pgsrc::servers_or_skip(TEST).await else {
        return;
    };
    for src in sources {
        // COLLECT first, assert last, for the same reason as the slot test: this test drives the
        // teardown by hand, and the run must leave nothing behind on the way to its own red.
        let mut fx = Fixture::create(&src, "clean").await.unwrap();
        let mut run = NeutralRun::new(common::derive_seed(common::base_seed(), TEST));
        let ops = pgsrc::run_batches(fx.client_mut(), &mut run, 2, common::scaled(30))
            .await
            .unwrap();
        let mine = run.counts();
        let server = fx.counts().await.unwrap();
        let (schema, publication, slot) =
            (fx.schema.clone(), fx.publication.clone(), fx.slot.clone());
        let gone = fx.teardown().await;

        let c = src.client().await.unwrap();
        let schemas = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_namespace WHERE nspname = $1::text",
            &schema,
            "schema",
        )
        .await
        .unwrap();
        let rels = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_class c \
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1::text",
            &schema,
            "relation",
        )
        .await
        .unwrap();
        let pubs = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_publication WHERE pubname = $1::text",
            &publication,
            "publication",
        )
        .await
        .unwrap();
        let slots = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_replication_slots \
              WHERE slot_name = $1::text",
            &slot,
            "slot",
        )
        .await
        .unwrap();
        drop(c);

        // Everything the server and the generator said, now that nothing of ours is left to say it.
        assert!(
            ops > 0,
            "[{}] the corpus performed no row-level operation",
            src.flavor
        );
        assert!(
            mine.entities >= 1,
            "[{}] the corpus left no entity behind: {mine:?}",
            src.flavor
        );
        assert_eq!(
            server, mine,
            "[{}] the server holds {server:?} and the generator its own {mine:?}",
            src.flavor
        );
        if let Err(e) = gone {
            panic!("[{}] the fixture's teardown failed: {e:#}", src.flavor);
        }
        println!(
            "[{}/clean] wrote {ops} row operations, server held {server:?}, then nothing",
            src.flavor
        );
        assert_eq!(
            (schemas, rels, pubs, slots),
            (0, 0, 0, 0),
            "[{}] teardown of {schema} left {schemas} schema row(s), {rels} relation(s), {pubs} \
             publication(s) and {slots} slot(s) behind on a server the whole grid shares",
            src.flavor
        );
    }
}

/// One leftover count: a statement, its one text argument, and what it counts.
async fn leftover(client: &Client, sql: &str, arg: &str, what: &str) -> Result<i64> {
    let rows = client
        .query(sql, &[&arg.to_string()])
        .await
        .with_context(|| format!("the leftover read for {what}"))?;
    let row = rows
        .first()
        .ok_or_else(|| anyhow!("{what} leftover count answered no row"))?;
    row.try_get::<_, i64>(0)
        .with_context(|| format!("{what} leftover count (bigint, NOT NULL)"))
}

// ---------------------------------------------------------------------------------------------
// 5. The corpus, through scenario_pg
// ---------------------------------------------------------------------------------------------

/// `run_batches` over the neutral trio, once per PostgreSQL entry — which makes this test the proof
/// that `scenario_pg` runs its closure per entry and reports a failure with its flavor. The server
/// is the judge of what a round was worth: every table's `count(*)` against the generator's own
/// bookkeeping, cascade rows included.
#[test]
fn pgsrc_harness_run_batches_writes_the_neutral_trio() {
    const TEST: &str = "pgsrc_harness_run_batches_writes_the_neutral_trio";
    pgsrc::scenario_pg(TEST, move |src| async move {
        // `with_fixture`, and not a create/teardown pair around the body: the body asserts, and an
        // assert that panicked walked straight past the teardown, leaving the schema, the
        // publication and the slot on a server the whole grid shares.
        let body_src = Source::clone(&src);
        pgsrc::with_fixture(&src, "batch", move |fx| run_corpus(body_src, fx)).await
    });
}

/// The corpus half of [`pgsrc_harness_run_batches_writes_the_neutral_trio`].
async fn run_corpus(src: Source, mut fx: Fixture) -> Result<()> {
    let mut run = NeutralRun::new(common::derive_seed(common::base_seed(), "trio-corpus"));
    let rounds = 3;
    let per_round = pgsrc::rows(40);
    let ops = pgsrc::run_batches(fx.client_mut(), &mut run, rounds, per_round).await?;
    // Every round writes at least one row into each of the three tables, so a run this short still
    // has a floor: below it the round produced nothing and the equality below would be about zero.
    assert!(
        ops >= rounds * 3,
        "[{}] {rounds} rounds of {per_round} rows performed {ops} row-level operations: fewer \
         than one per table per round",
        src.flavor
    );

    // The generator's bookkeeping against the server's counts. This equality is what pins the
    // cascades: the deleted `items` took their `links` with them on the server and only on the
    // server, so a generator that forgets cascade rows states a number `count(*)` contradicts.
    let server = fx.counts().await?;
    let mine = run.counts();
    assert_eq!(
        server, mine,
        "[{}] after {rounds} rounds the server holds {server:?} and the generator believes {mine:?}",
        src.flavor
    );
    assert!(
        mine.entities >= 1,
        "[{}] a round may delete an entity and its subtree but never the last one: {mine:?}",
        src.flavor
    );
    println!(
        "[{}/batch] {rounds} rounds of {per_round} rows: {ops} row operations, server holds {server:?}",
        src.flavor
    );

    // The FKs held: a child whose parent a later round cascaded away must not exist. The same claim
    // as the equality above, from the side the stream carries.
    let c = fx.fresh_client().await?;
    for (child, parent, fk) in [
        ("items", "entities", "entity_id"),
        ("links", "entities", "entity_id"),
        ("links", "items", "item_id"),
    ] {
        let sql = format!(
            "SELECT pg_catalog.count(*) FROM {s}.{child} ch WHERE NOT EXISTS \
             (SELECT 1 FROM {s}.{parent} p WHERE p.id = ch.{fk})",
            s = qid(&fx.schema),
        );
        let rows = c
            .query(sql.as_str(), &[])
            .await
            .with_context(|| format!("the orphan check for {child}.{fk}"))?;
        let row = rows
            .first()
            .ok_or_else(|| anyhow!("the orphan check answered no row"))?;
        let orphans: i64 = row
            .try_get(0)
            .with_context(|| format!("the orphan count of {child}.{fk} (bigint, NOT NULL)"))?;
        assert_eq!(
            orphans, 0,
            "[{}] {child} holds {orphans} row(s) whose {fk} names no {parent}: the corpus wrote a \
             child its parent never had, so the stream would deliver a row no view can join",
            src.flavor
        );
    }
    drop(c);
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// 6. The oracle, over a PostgreSQL source
// ---------------------------------------------------------------------------------------------

/// The oracle view is created in the fixture's schema, read from there, and compared with what the
/// same rows group to in Rust: the read PR S5b's suites are built on ("the oracle is read from PG
/// itself, so no cross-engine type-map noise"), proved here without an engine so that a later red
/// can only be about the views.
#[test]
fn pgsrc_harness_oracle_view_reads_the_trio() {
    const TEST: &str = "pgsrc_harness_oracle_view_reads_the_trio";
    pgsrc::scenario_pg(TEST, move |src| async move {
        // Same reason as the corpus test: the comparison below is a `panic!` on a diff, and a diff
        // is exactly the day this leg must not leave an object behind.
        let body_src = Source::clone(&src);
        pgsrc::with_fixture(&src, "orcl", move |fx| oracle_over_the_trio(body_src, fx)).await
    });
}

/// The grouped shape — the one every grouped view of the plan's shape list rests on — over the trio.
async fn oracle_over_the_trio(src: Source, mut fx: Fixture) -> Result<()> {
    let mut run = NeutralRun::new(common::derive_seed(common::base_seed(), "orcl-corpus"));
    let ops = pgsrc::run_batches(fx.client_mut(), &mut run, 2, pgsrc::rows(30)).await?;

    let spec = ViewSpec::new(
        "lv_items_by_cat",
        oracle::Kind::Incremental,
        "SELECT cat, count(*) AS n, sum(qty) AS qty FROM items GROUP BY cat",
    );
    pgsrc::install_oracle(fx.client(), &fx.schema, &spec).await?;
    let from_pg = pgsrc::fetch_oracle(fx.client(), &fx.schema, &spec).await?;

    // The same grouping, computed in Rust from the rows the source-side read returns: two
    // independent answers, so an equality here is not one SQL statement agreeing with itself.
    let items = pgsrc::fetch(fx.client(), &fx.schema, "items").await?;
    let cat = items
        .columns
        .iter()
        .position(|c| c == "cat")
        .context("the trio's items has no cat column")?;
    let qty_i = items
        .columns
        .iter()
        .position(|c| c == "qty")
        .context("the trio's items has no qty column")?;
    let mut grouped: BTreeMap<Vec<u8>, (i64, i64)> = BTreeMap::new();
    for row in &items.rows {
        let key = row[cat]
            .as_ref()
            .ok_or_else(|| anyhow!("the corpus wrote a NULL cat"))?
            .clone();
        // The oracle's `sum(qty)` and `count(*)` come back as text of a bigint, the way every cell of
        // a source read does (`fetch_pg` casts to text), so the Rust half parses the same text.
        let qty_raw = row[qty_i]
            .as_ref()
            .ok_or_else(|| anyhow!("the corpus wrote a NULL qty"))?;
        let qty: i64 = std::str::from_utf8(qty_raw)
            .with_context(|| format!("qty is not utf-8: {qty_raw:?}"))?
            .parse()
            .with_context(|| {
                format!(
                    "qty is not a number: {:?}",
                    String::from_utf8_lossy(qty_raw)
                )
            })?;
        let e = grouped.entry(key).or_insert((0, 0));
        e.0 += 1;
        e.1 += qty;
    }
    let expected = oracle::Table {
        columns: vec!["cat".to_string(), "n".to_string(), "qty".to_string()],
        rows: grouped
            .iter()
            .map(|(cat, (n, qty))| {
                vec![
                    Some(cat.clone()),
                    Some(n.to_string().into_bytes()),
                    Some(qty.to_string().into_bytes()),
                ]
            })
            .collect(),
    };
    assert!(
        !expected.rows.is_empty(),
        "[{}] the corpus wrote no item at all ({ops} row operations)",
        src.flavor
    );
    assert_eq!(
        from_pg.columns,
        vec!["cat".to_string(), "n".to_string(), "qty".to_string()],
        "[{}] the oracle view's columns are {:?}, expected cat/n/qty as the SELECT names them",
        src.flavor,
        from_pg.columns
    );
    if let Some(diff) = oracle::diff_tables(&expected, &from_pg, 20) {
        panic!(
            "[{}] the oracle over the PostgreSQL source disagrees with the same rows grouped in \
             Rust ({} grouped row(s) vs {} from the server):\n{diff}",
            src.flavor,
            expected.rows.len(),
            from_pg.rows.len()
        );
    }
    println!(
        "[{}/orcl] the oracle view of {} agrees with the Rust grouping over {} item row(s)",
        src.flavor,
        fx.schema,
        items.rows.len()
    );
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// 7. The promise the leg's own header makes: a failed case leaves nothing behind
// ---------------------------------------------------------------------------------------------

/// The sentence in `scripts/pgsrc-legs.d/24-harness-selftest.sh` that says a failure "leaves no
/// schema, publication or slot behind", tested against the server.
///
/// This is the one test here that fails ON PURPOSE, and the only one that tests the harness's
/// behaviour under its own red: every other test passes or fails on what the server says about the
/// objects, and none of them notices a teardown that never ran. A leaked slot is the expensive
/// failure of a shared test server — it pins WAL for every other leg on that machine — and it is
/// invisible on the run that causes it, which is why this promise is proven by a `panic!` rather
/// than asserted in a comment.
///
/// It drives [`pgsrc::with_fixture`] and not `Fixture::teardown` directly: `teardown` is what
/// [`pgsrc_harness_teardown_leaves_the_schema_clean`] covers on the happy path, and the helper is
/// the door PR S5b's five suites walk through, so a guarantee that only holds when a test remembers
/// to call something is worth nothing.
#[tokio::test]
async fn pgsrc_harness_a_failed_case_leaves_nothing_behind() {
    const TEST: &str = "pgsrc_harness_a_failed_case_leaves_nothing_behind";
    /// In the panic's own message, and then in what this test looks for: the resumed panic has to
    /// carry the case's words, or a harness that swallowed failures would still look clean.
    const LEAK_PROBE: &str = "leak-probe: this case fails on purpose";

    let Some(sources) = pgsrc::servers_or_skip(TEST).await else {
        return;
    };
    for src in sources {
        // What the case saw before it died. It has to live out here: a panic destroys everything the
        // case owned, including the fixture whose names this test must then go and look for.
        let seen: Arc<Mutex<Option<Left>>> = Arc::new(Mutex::new(None));
        let seen_in = Arc::clone(&seen);
        let body_src = src.clone();
        // The case runs in a task of its own on purpose: the panic `with_fixture` resumes then
        // arrives as a `JoinError`, which is how this test can be handed the panic and still go on
        // to ask the server what survived.
        let spawned = tokio::spawn(async move {
            // Annotated, because the case's last statement is a `panic!` and `with_fixture` is
            // generic over what the case returns: without this the compiler is left guessing what
            // the never-type of a deliberately failing case should become.
            let outcome: Result<()> = pgsrc::with_fixture(&body_src, "leak", move |mut fx| {
                let seen_in = Arc::clone(&seen_in);
                async move {
                    *seen_in.lock().unwrap() = Some(Left {
                        schema: fx.schema.clone(),
                        publication: fx.publication.clone(),
                        slot: fx.slot.clone(),
                    });
                    // Rows first: an empty schema is easy to leave behind, a schema holding a corpus
                    // is what makes "left nothing" a claim instead of a tautology.
                    let mut run =
                        NeutralRun::new(common::derive_seed(common::base_seed(), "leak-corpus"));
                    pgsrc::run_batches(fx.client_mut(), &mut run, 1, pgsrc::rows(10)).await?;
                    panic!("{LEAK_PROBE}");
                }
            })
            .await;
            outcome
        })
        .await;

        // (1) the case's panic reached the caller, with its own message.
        let err = spawned.err().expect(
            "the panicking case returned Ok: with_fixture swallowed the failure, so a leg could \
             go green on a body that never finished",
        );
        assert!(
            err.is_panic(),
            "the case's failure reached the caller as {err}, not as a panic — the teardown still \
             ran, but libtest would never have shown the test's own message"
        );
        let said = common::panic_msg(err.into_panic());
        assert!(
            said.contains(LEAK_PROBE),
            "the resumed panic lost what the case said (looking for {LEAK_PROBE:?} in {said:?})"
        );

        // (2) and the server holds none of what it made.
        let seen = seen
            .lock()
            .unwrap()
            .clone()
            .expect("the case died before it recorded its own objects: nothing was checked");
        let c = src.client().await.unwrap();
        let schemas = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_namespace WHERE nspname = $1::text",
            &seen.schema,
            "schema",
        )
        .await
        .unwrap();
        let rels = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_class c \
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1::text",
            &seen.schema,
            "relation",
        )
        .await
        .unwrap();
        let pubs = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_publication WHERE pubname = $1::text",
            &seen.publication,
            "publication",
        )
        .await
        .unwrap();
        let slots = leftover(
            &c,
            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_replication_slots \
              WHERE slot_name = $1::text",
            &seen.slot,
            "slot",
        )
        .await
        .unwrap();
        drop(c);
        assert_eq!(
            (schemas, rels, pubs, slots),
            (0, 0, 0, 0),
            "[{}] a case that panicked left {schemas} schema row(s), {rels} relation(s), {pubs} \
             publication(s) and {slots} slot(s) of {} behind: the slot is the one that pins WAL for \
             every other leg on this server",
            src.flavor, seen.schema
        );
        println!(
            "[{}/leak] a case that panicked ({} row operations written) left 0 of 4 objects behind",
            src.flavor, LEAK_PROBE
        );
    }
}

/// The three names of the fixture the panicking case made, kept by the test rather than by the case.
#[derive(Clone)]
struct Left {
    schema: String,
    publication: String,
    slot: String,
}
