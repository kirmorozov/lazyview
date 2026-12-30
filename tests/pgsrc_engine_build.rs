//! The engine's first build of a PostgreSQL source (issue #57, step E3a), behind the test hook
//! `LAZYVIEW_TEST_PG_SOURCE=1`.
//!
//! Each leg gives the engine a source database of its own — the database and the schema its DSN
//! names, as the engine reads a PostgreSQL source's tables in the schema of its DSN — with its own
//! tables (every one `REPLICA IDENTITY FULL` unless a leg says otherwise) and its own publication,
//! and proves one thing about the start:
//!
//! - `first_snapshot_converges`: two views are built from ONE exported snapshot (the slot is created
//!   once, with it), each target holds exactly the source's rows (the relational oracle), the layout
//!   the read-only probe derived keeps the catalog's NOT NULL and the view's key, the saved cursor is
//!   the snapshot's own point with the cluster's identity, and a restart resumes both tables — no
//!   second slot, no build.
//! - `preflight_is_per_view_and_mixed_case`: a quoted mixed-case table and its folded twin both pass
//!   the view's half of the connect gate and build with their exact names, while a view over a table
//!   that logs no whole old row is refused alone, with the `ALTER TABLE` the DBA runs.
//! - `missing_saved_cursor_stops`: views that applied changes with no saved cursor stop the start
//!   with the operator's line, and no slot is made.
//! - `pg_meta_round_trip`: the same first build with lazyview's own tables on a PostgreSQL endpoint.
//!
//! What a change committed after the snapshot does to a built view is E3b's (its refresh reads) and
//! E3c's (the snapshot fence); these legs write nothing to a view's table once the engine runs.
//!
//! Needs the PostgreSQL sources (`common::pgsrc::SOURCE_VARS`) and, for the MySQL-metadata legs,
//! one MySQL-family server in `LAZYVIEW_TEST_DSNS` — `tmp/lvs-suite.sh` flavors `mysql84+pg17`,
//! `mysql84+pg18`, `mysql84+pg19`. Every wait is a bounded condition wait.

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use common::pg::{connect, qid};
use common::pgsrc::{scenario_pg, Source};
use lazyview::config::Config;
use lazyview::pgsrc::slot::{parse_cursor, slot_name};
use mysql_async::prelude::*;
use tokio_postgres::Client;

/// What every bounded wait of these legs allows: a first build of a few rows and its swap are well
/// under a second at the cadences below, so this only ends a run that is not moving at all.
const BOUND: Duration = Duration::from_secs(90);

/// The line the engine logs when it creates the slot with the first build's snapshot.
const EXPORTED: &str = "the first build's slot is created with its snapshot";
/// The line a resumed view's table logs.
const RESUMED: &str = "resuming existing materialized table";

#[test]
fn pgsrc_engine_build_first_snapshot_converges() {
    const TEST: &str = "pgsrc_engine_build_first_snapshot_converges";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3abuild").await?;
        let r = first_snapshot_converges(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn first_snapshot_converges(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE items (id bigint PRIMARY KEY, label text NOT NULL, qty integer, note text)",
        "INSERT INTO items VALUES (1, 'a', 3, 'x'), (2, 'b', NULL, 'y'), (3, 'a', 5, NULL), \
         (4, 'c', 7, 'z')",
    ])
    .await?;
    src.publish(&["items"]).await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        meta.define("CREATE VIEW v_items AS SELECT id, label, qty FROM items")
            .await?;
        meta.define(
            "CREATE VIEW v_by_label AS SELECT label, COUNT(*) AS n, SUM(qty) AS total \
             FROM items GROUP BY label",
        )
        .await?;
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;

        // 1. The first start: ONE export, two builds from it.
        let mut eng = spawn(&env, &logs, 0)?;
        for v in ["v_items", "v_by_label"] {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        let exported = eng.wait_log_line(EXPORTED, BOUND).await?;
        let point = field(&exported, "consistent_point=")?;
        if count_in(&eng.log_path, EXPORTED)? != 1 {
            bail!("the start exported more than one snapshot: one slot serves the whole wave");
        }
        if src.slot_count().await? != 1 {
            bail!("the source holds no single slot `{}`", src.slot);
        }
        let admitted = eng
            .wait_log_line("PostgreSQL stream admitted", BOUND)
            .await?;
        if field(&admitted, "start=")?.split('[').next() != Some(point.as_str()) {
            bail!("the stream was admitted at `{admitted}`, the snapshot's point is {point}");
        }
        let saved = meta.saved_cursor(&src.instance).await?;
        if !saved.contains("[g=") {
            bail!("the saved cursor `{saved}` carries no cluster identity");
        }
        if lsn_of(&saved)? < parse_cursor(&point)? {
            bail!("the saved cursor `{saved}` is below the snapshot's point {point}");
        }

        // 2. The targets hold the source's rows: the oracle is the same SELECT on the source.
        src.same_rows(
            "SELECT id, label, qty FROM items ORDER BY id",
            "v_items",
            "id, label, qty",
        )
        .await?;
        src.same_rows(
            "SELECT label, COUNT(*), SUM(qty) FROM items GROUP BY label ORDER BY label",
            "v_by_label",
            "label, n, total",
        )
        .await?;
        // The read-only probe's layout: NOT NULL from the catalog, nullable where it may be NULL,
        // and the view's unit as the table's primary key.
        let nulls = src.nullable_columns("v_items").await?;
        if nulls != ["qty"] {
            bail!("v_items: nullable columns {nulls:?}, the catalog says only `qty` may be NULL");
        }
        if !src.has_primary_key("v_items").await? {
            bail!("v_items has no primary key: its unit `id` is NOT NULL and unique");
        }

        // 3. A restart resumes both tables from the saved cursor: no export, no build.
        eng.stop().await?;
        let mut eng = spawn(&env, &logs, 1)?;
        common::wait_until("both views resumed", BOUND, || {
            let alive = eng.check_alive();
            let log = eng.log_path.clone();
            async move {
                alive?;
                Ok(count_in(&log, RESUMED)? >= 2)
            }
        })
        .await?;
        eng.wait_log_line("PostgreSQL stream admitted", BOUND)
            .await?;
        if count_in(&eng.log_path, EXPORTED)? != 0 {
            bail!("the restart exported a snapshot: a saved cursor resumes, it never rebuilds");
        }
        let built = eng.snapshot().full_rebuilds;
        if built != 0 {
            bail!("the restart built {built} view(s); both were resumed");
        }
        if src.slot_count().await? != 1 {
            bail!("the restart left other than one slot");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

#[test]
fn pgsrc_engine_build_preflight_is_per_view_and_mixed_case() {
    const TEST: &str = "pgsrc_engine_build_preflight_is_per_view_and_mixed_case";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3agate").await?;
        let r = preflight_is_per_view(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn preflight_is_per_view(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&[
        "CREATE TABLE \"MixedCase\" (\"Id\" bigint PRIMARY KEY, \"Label\" text NOT NULL)",
        "CREATE TABLE mixedcase (id bigint PRIMARY KEY, label text)",
        "CREATE TABLE plain_ident (id bigint PRIMARY KEY, v text)",
        "INSERT INTO \"MixedCase\" VALUES (1, 'upper'), (2, 'Upper')",
        "INSERT INTO mixedcase VALUES (10, 'lower'), (11, NULL)",
        "INSERT INTO plain_ident VALUES (1, 'p')",
    ])
    .await?;
    // `plain_ident` keeps the default identity: its updates log only the key, not the whole row.
    src.exec(&["ALTER TABLE plain_ident REPLICA IDENTITY DEFAULT"])
        .await?;
    src.publish(&["\"MixedCase\"", "mixedcase", "plain_ident"])
        .await?;
    let meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        meta.define("CREATE VIEW v_quoted AS SELECT \"Id\", \"Label\" FROM \"MixedCase\"")
            .await?;
        meta.define("CREATE VIEW v_folded AS SELECT ID, Label FROM MixedCase")
            .await?;
        meta.define("CREATE VIEW v_refused AS SELECT id, v FROM plain_ident")
            .await?;
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        let why = meta.wait_state(&mut eng, "v_refused", "error").await?;
        for words in [
            "REPLICA IDENTITY FULL",
            "ALTER TABLE",
            "plain_ident",
            "v_refused",
        ] {
            if !why.contains(words) {
                bail!("v_refused's error does not name {words:?}: {why}");
            }
        }
        for v in ["v_quoted", "v_folded"] {
            meta.wait_state(&mut eng, v, "ready").await?;
        }
        src.same_rows(
            "SELECT \"Id\", \"Label\" FROM \"MixedCase\" ORDER BY 1",
            "v_quoted",
            "\"Id\", \"Label\"",
        )
        .await?;
        src.same_rows(
            "SELECT id, label FROM mixedcase ORDER BY 1",
            "v_folded",
            "id, label",
        )
        .await?;
        if count_in(&eng.log_path, EXPORTED)? != 1 {
            bail!("the two healthy views were not built from one exported snapshot");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

#[test]
fn pgsrc_engine_build_missing_saved_cursor_stops() {
    const TEST: &str = "pgsrc_engine_build_missing_saved_cursor_stops";
    scenario_pg(TEST, |source| async move {
        let Some(my) = mysql_meta_server(TEST) else {
            return Ok(());
        };
        let src = SrcDb::create(&source, "e3astop").await?;
        let r = missing_saved_cursor_stops(&src, &my).await;
        finish(r, src, &source).await
    });
}

async fn missing_saved_cursor_stops(src: &SrcDb, my_dsn: &str) -> Result<()> {
    src.exec(&["CREATE TABLE items (id bigint PRIMARY KEY, v text)"])
        .await?;
    src.publish(&["items"]).await?;
    let mut meta = MyMeta::create(my_dsn, &src.name).await?;
    let r = async {
        meta.define("CREATE VIEW v_items AS SELECT id, v FROM items")
            .await?;
        // A view that applied changes, and no saved cursor: the status row is missing.
        meta.my
            .query_drop(format!(
                "INSERT INTO `{}`.`_lazyview_state` \
                 (name, target, definition_id, definition_hash, mode, state, managed) \
                 VALUES ('v_items', 'source', 1, '0000000000000000', 'incremental', 'ready', 1)",
                meta.schema
            ))
            .await?;
        let env = engine_env(src, &meta.env_meta_dsn(), &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        let Some(death) = eng.wait_death(BOUND).await else {
            bail!("the engine started on views that applied changes with no saved cursor");
        };
        for words in [
            "holds no saved cursor",
            "LAZYVIEW_START_MODE=rebuild",
            &src.slot,
        ] {
            if !death.contains(words) {
                bail!("the stop does not name {words:?}: {death}");
            }
        }
        if src.slot_count().await? != 0 {
            bail!("the stopped start created the slot `{}`", src.slot);
        }
        Ok(())
    }
    .await;
    meta.drop().await;
    r
}

#[test]
fn pgsrc_engine_build_pg_meta_round_trip() {
    const TEST: &str = "pgsrc_engine_build_pg_meta_round_trip";
    scenario_pg(TEST, |source| async move {
        let src = SrcDb::create(&source, "e3apgmeta").await?;
        let r = pg_meta_round_trip(&src, &source).await;
        finish(r, src, &source).await
    });
}

async fn pg_meta_round_trip(src: &SrcDb, source: &Source) -> Result<()> {
    src.exec(&[
        "CREATE TABLE items (id bigint PRIMARY KEY, v text NOT NULL)",
        "INSERT INTO items VALUES (1, 'a'), (2, 'b')",
    ])
    .await?;
    src.publish(&["items"]).await?;
    // lazyview's own tables in a database of their own on the same server: the store is not the
    // source's endpoint, so its saves are not WAL the slot waits to read back.
    let meta = PgMeta::create(source).await?;
    let r = async {
        meta.define("CREATE VIEW v_items AS SELECT id, v FROM items")
            .await?;
        let env = engine_env(src, &meta.dsn, &meta.defs);
        let logs = logs_dir(src)?;
        let mut eng = spawn(&env, &logs, 0)?;
        meta.wait_ready(&mut eng, "v_items").await?;
        let exported = eng.wait_log_line(EXPORTED, BOUND).await?;
        let point = parse_cursor(&field(&exported, "consistent_point=")?)?;
        src.same_rows("SELECT id, v FROM items ORDER BY id", "v_items", "id, v")
            .await?;
        let saved = meta.saved_cursor(&src.instance).await?;
        if !saved.contains("[g=") || lsn_of(&saved)? < point {
            bail!("the PostgreSQL store saved `{saved}`, the snapshot's point is {point}");
        }
        eng.stop().await?;
        Ok(())
    }
    .await;
    meta.drop(source).await;
    r
}

// ---------------------------------------------------------------------------------------------
// The source
// ---------------------------------------------------------------------------------------------

/// A source database of one leg: the database and the schema of one name (the engine reads in
/// the schema its DSN names), the leg's publication and instance, and a session in the schema.
struct SrcDb {
    flavor: String,
    name: String,
    dsn: String,
    client: Client,
    publication: String,
    instance: String,
    slot: String,
}

impl SrcDb {
    async fn create(source: &Source, tag: &str) -> Result<Self> {
        let suffix: String = (0..6)
            .map(|_| (b'a' + rand::random::<u8>() % 26) as char)
            .collect();
        let name = format!("lvt_{tag}_{suffix}");
        let admin = connect(&source.base_dsn).await?;
        admin
            .batch_execute(&format!("CREATE DATABASE {}", qid(&name)))
            .await
            .with_context(|| format!("[{}] CREATE DATABASE {name}", source.flavor))?;
        drop(admin);
        let dsn = common::dsn_with_db(&source.base_dsn, &name);
        let client = connect(&dsn).await?;
        client
            .batch_execute(&format!(
                "CREATE SCHEMA {q}; SET search_path TO {q}",
                q = qid(&name)
            ))
            .await?;
        let instance = format!("lvt-{tag}-{suffix}");
        Ok(SrcDb {
            flavor: source.flavor.clone(),
            publication: format!("{name}_pub"),
            slot: slot_name(&instance),
            instance,
            name,
            dsn,
            client,
        })
    }

    async fn exec(&self, statements: &[&str]) -> Result<()> {
        for s in statements {
            self.client
                .batch_execute(s)
                .await
                .with_context(|| format!("[{}] {s}", self.flavor))?;
        }
        Ok(())
    }

    /// Every table of the schema `REPLICA IDENTITY FULL` except the ones a leg set otherwise
    /// (`plain_ident`), and the publication of `tables`, all four row kinds.
    async fn publish(&self, tables: &[&str]) -> Result<()> {
        for t in tables {
            if *t != "plain_ident" {
                self.exec(&[&format!("ALTER TABLE {t} REPLICA IDENTITY FULL")])
                    .await?;
            }
        }
        self.exec(&[&format!(
            "CREATE PUBLICATION {} FOR TABLE {} WITH (publish = 'insert,update,delete,truncate')",
            qid(&self.publication),
            tables.join(", ")
        )])
        .await
    }

    async fn slot_count(&self) -> Result<i64> {
        let row = self
            .client
            .query_one(
                "SELECT count(*) FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
                &[&self.slot],
            )
            .await?;
        Ok(row.try_get(0)?)
    }

    /// The rows of `sql`, every cell as text.
    async fn text_rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let rows = self
            .client
            .query(sql, &[])
            .await
            .with_context(|| format!("[{}] {sql}", self.flavor))?;
        rows.iter()
            .map(|r| {
                (0..r.len())
                    .map(|i| r.try_get::<_, Option<String>>(i).map_err(Into::into))
                    .collect()
            })
            .collect()
    }

    /// The view's table on the `source` target (this schema) holds exactly the oracle's rows: both
    /// read as text, by position, ordered by their first column (in its own type).
    async fn same_rows(&self, oracle: &str, view: &str, cols: &str) -> Result<()> {
        let cols: Vec<&str> = cols.split(", ").collect();
        let names: Vec<String> = (1..=cols.len()).map(|i| format!("c{i}")).collect();
        let want = self
            .text_rows(&format!(
                "SELECT {} FROM ({oracle}) AS o({}) ORDER BY o.c1",
                names
                    .iter()
                    .map(|c| format!("o.{c}::text"))
                    .collect::<Vec<_>>()
                    .join(", "),
                names.join(", ")
            ))
            .await?;
        let got = self
            .text_rows(&format!(
                "SELECT {} FROM {}.{} ORDER BY {}",
                cols.iter()
                    .map(|c| format!("({c})::text"))
                    .collect::<Vec<_>>()
                    .join(", "),
                qid(&self.name),
                qid(view),
                cols[0]
            ))
            .await?;
        if want.is_empty() || got != want {
            bail!(
                "[{}] {view} holds {got:?}, the source answers {want:?}",
                self.flavor
            );
        }
        Ok(())
    }

    /// The visible columns of the view's table that may hold NULL, in column order.
    async fn nullable_columns(&self, view: &str) -> Result<Vec<String>> {
        let rows = self
            .client
            .query(
                "SELECT column_name::text FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = $2 AND is_nullable = 'YES' \
                 AND column_name NOT LIKE '\\_lv\\_%' ORDER BY ordinal_position",
                &[&self.name, &view],
            )
            .await?;
        rows.iter()
            .map(|r| r.try_get::<_, String>(0).map_err(Into::into))
            .collect()
    }

    async fn has_primary_key(&self, view: &str) -> Result<bool> {
        let row = self
            .client
            .query_one(
                "SELECT count(*) FROM pg_catalog.pg_index i \
                 JOIN pg_catalog.pg_class c ON c.oid = i.indrelid \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2 AND i.indisprimary",
                &[&self.name, &view],
            )
            .await?;
        Ok(row.try_get::<_, i64>(0)? == 1)
    }

    /// The slot (once no stream holds it) and the database go. Bounded: an engine that stopped
    /// lets go of its walsender within the wait.
    async fn drop(self, source: &Source) -> Result<()> {
        let me = &self;
        common::wait_until("the leg's slot to be dropped", BOUND, || async move {
            let dropped = me
                .client
                .query(
                    "SELECT pg_catalog.pg_drop_replication_slot(slot_name) \
                     FROM pg_catalog.pg_replication_slots WHERE slot_name = $1 AND NOT active",
                    &[&me.slot],
                )
                .await;
            Ok(dropped.is_ok() && me.slot_count().await? == 0)
        })
        .await?;
        drop(self.client);
        let admin = connect(&source.base_dsn).await?;
        admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                qid(&self.name)
            ))
            .await
            .with_context(|| format!("[{}] DROP DATABASE {}", source.flavor, self.name))
    }
}

/// The leg's result, after the leg's source database is gone either way: a cleanup failure is
/// reported beside a red, and is the red of a green run.
async fn finish(r: Result<()>, src: SrcDb, source: &Source) -> Result<()> {
    let flavor = src.flavor.clone();
    let gone = src.drop(source).await;
    match (r, gone) {
        (Ok(()), gone) => gone,
        (Err(e), Ok(())) => Err(e.context(format!("[{flavor}]"))),
        (Err(e), Err(g)) => Err(e.context(format!("[{flavor}] (and its cleanup failed: {g:#})"))),
    }
}

// ---------------------------------------------------------------------------------------------
// lazyview's own tables
// ---------------------------------------------------------------------------------------------

/// The MySQL-family server of `LAZYVIEW_TEST_DSNS`, or the explicit SKIP.
fn mysql_meta_server(test: &str) -> Option<String> {
    match common::servers().and_then(|s| s.into_iter().next()) {
        Some(s) => Some(s.base_dsn),
        None => {
            common::skip_scenario(
                test,
                "no MySQL-family server in LAZYVIEW_TEST_DSNS for lazyview's own tables",
            );
            None
        }
    }
}

/// lazyview's own tables on the MySQL-family server: the service's database (named like the source's
/// schema, as the engine names it; the metadata DSN names it too, since a MySQL-family store keeps
/// its tables in the database its session reads) and a definitions database of the leg's own.
struct MyMeta {
    my: mysql_async::Conn,
    dsn: String,
    schema: String,
    defs: String,
}

impl MyMeta {
    async fn create(base_dsn: &str, schema: &str) -> Result<Self> {
        let defs = format!("{schema}_defs");
        let mut admin = mysql_async::Conn::from_url(base_dsn).await?;
        admin
            .query_drop(format!("CREATE DATABASE `{schema}`"))
            .await?;
        admin
            .query_drop(format!("CREATE DATABASE `{defs}`"))
            .await?;
        drop(admin);
        let dsn = common::dsn_with_db(base_dsn, schema);
        let mut my = mysql_async::Conn::from_url(dsn.as_str()).await?;
        lazyview::meta::ensure(&mut my, schema, &defs).await?;
        Ok(MyMeta {
            my,
            dsn,
            schema: schema.to_string(),
            defs,
        })
    }

    fn env_meta_dsn(&self) -> String {
        self.dsn.clone()
    }

    async fn define(&self, definition: &str) -> Result<()> {
        let mut c = mysql_async::Conn::from_url(self.dsn.as_str()).await?;
        c.exec_drop(
            format!(
                "INSERT INTO `{}`.`_lazyview` (definition) VALUES (?)",
                self.defs
            ),
            (definition,),
        )
        .await?;
        Ok(())
    }

    /// Waits for `view`'s state on target `source` to read `want`; answers its `last_error`.
    async fn wait_state(&self, eng: &mut common::Engine, view: &str, want: &str) -> Result<String> {
        let sql = format!(
            "SELECT state, last_error FROM `{}`.`_lazyview_state` \
             WHERE name = ? AND target = 'source'",
            self.schema
        );
        let read = || async {
            let mut c = mysql_async::Conn::from_url(self.dsn.as_str()).await?;
            let row: Option<(String, Option<String>)> = c.exec_first(sql.as_str(), (view,)).await?;
            Ok::<_, anyhow::Error>(row)
        };
        common::wait_until(&format!("{view} to read `{want}`"), BOUND, || {
            let alive = eng.check_alive();
            let row = read();
            async move {
                alive?;
                Ok(row.await?.is_some_and(|(state, _)| state == want))
            }
        })
        .await?;
        Ok(read().await?.and_then(|(_, why)| why).unwrap_or_default())
    }

    async fn saved_cursor(&self, instance: &str) -> Result<String> {
        let mut c = mysql_async::Conn::from_url(self.dsn.as_str()).await?;
        let cursor: Option<Option<String>> = c
            .exec_first(
                format!(
                    "SELECT binlog_cursor FROM `{}`.`_lazyview_status` WHERE instance_id = ?",
                    self.schema
                ),
                (instance,),
            )
            .await?;
        cursor
            .flatten()
            .with_context(|| format!("no saved cursor for instance `{instance}`"))
    }

    async fn drop(mut self) {
        let _ = self
            .my
            .query_drop(format!("DROP DATABASE `{}`", self.defs))
            .await;
        let _ = self
            .my
            .query_drop(format!("DROP DATABASE `{}`", self.schema))
            .await;
    }
}

/// lazyview's own tables on a PostgreSQL endpoint (M1b): a database of their own on the source's
/// server, the store's schema named like it and the definitions in a schema beside it.
struct PgMeta {
    name: String,
    dsn: String,
    defs: String,
    client: Client,
}

impl PgMeta {
    async fn create(source: &Source) -> Result<Self> {
        let suffix: String = (0..6)
            .map(|_| (b'a' + rand::random::<u8>() % 26) as char)
            .collect();
        let name = format!("lvt_e3ameta_{suffix}");
        let admin = connect(&source.base_dsn).await?;
        admin
            .batch_execute(&format!("CREATE DATABASE {}", qid(&name)))
            .await?;
        drop(admin);
        let dsn = common::dsn_with_db(&source.base_dsn, &name);
        let client = connect(&dsn).await?;
        let defs = format!("{name}_defs");
        // The definitions schema is the operator's (the setup run creates only the store's own).
        client
            .batch_execute(&format!("CREATE SCHEMA {}", qid(&defs)))
            .await?;
        lazyview::meta::postgres::ensure(&client, &name, &defs).await?;
        Ok(PgMeta {
            name,
            dsn,
            defs,
            client,
        })
    }

    async fn define(&self, definition: &str) -> Result<()> {
        self.client
            .execute(
                &format!(
                    "INSERT INTO {}._lazyview (definition) VALUES ($1)",
                    qid(&self.defs)
                ),
                &[&definition],
            )
            .await?;
        Ok(())
    }

    async fn wait_ready(&self, eng: &mut common::Engine, view: &str) -> Result<()> {
        let sql = format!(
            "SELECT state::text FROM {}._lazyview_state WHERE name = $1 AND target = 'source'",
            qid(&self.name)
        );
        common::wait_until(&format!("{view} to be ready"), BOUND, || {
            let alive = eng.check_alive();
            let sql = sql.clone();
            async move {
                alive?;
                let row = self.client.query_opt(&sql, &[&view]).await?;
                Ok(match row {
                    Some(r) => r.try_get::<_, Option<String>>(0)?.as_deref() == Some("ready"),
                    None => false,
                })
            }
        })
        .await
    }

    async fn saved_cursor(&self, instance: &str) -> Result<String> {
        let row = self
            .client
            .query_opt(
                &format!(
                    "SELECT binlog_cursor::text FROM {}._lazyview_status WHERE instance_id = $1",
                    qid(&self.name)
                ),
                &[&instance],
            )
            .await?
            .with_context(|| format!("no status row for instance `{instance}`"))?;
        row.try_get::<_, Option<String>>(0)?
            .with_context(|| format!("no saved cursor for instance `{instance}`"))
    }

    async fn drop(self, source: &Source) {
        drop(self.client);
        if let Ok(admin) = connect(&source.base_dsn).await {
            let _ = admin
                .batch_execute(&format!(
                    "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                    qid(&self.name)
                ))
                .await;
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The engine
// ---------------------------------------------------------------------------------------------

/// The engine's settings: the leg's source behind the hook, its publication and instance,
/// lazyview's tables at `meta_dsn`, short cadences.
fn engine_env(src: &SrcDb, meta_dsn: &str, defs: &str) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for (k, v) in [
        ("LAZYVIEW_DSN", src.dsn.as_str()),
        ("LAZYVIEW_TEST_PG_SOURCE", "1"),
        ("LAZYVIEW_TEST_META_DSN", meta_dsn),
        ("LAZYVIEW_TEST_PUBLICATION", src.publication.as_str()),
        ("LAZYVIEW_INSTANCE_ID", src.instance.as_str()),
        ("LAZYVIEW_DEFINITIONS_DATABASE", defs),
        ("LAZYVIEW_HEARTBEAT_MS", "200"),
        ("LAZYVIEW_POSITION_PERSIST_MS", "200"),
        ("LAZYVIEW_BATCH_WINDOW_MS", "50"),
        ("LAZYVIEW_HEALTH_ADDR", "off"),
    ] {
        env.insert(k.to_string(), v.to_string());
    }
    if let Ok(v) = std::env::var("LAZYVIEW_SUPERVISOR") {
        env.insert("LAZYVIEW_SUPERVISOR".into(), v);
    }
    env
}

fn logs_dir(src: &SrcDb) -> Result<std::path::PathBuf> {
    let logs = common::logs_root().join(&src.name);
    std::fs::create_dir_all(&logs)?;
    Ok(logs)
}

fn spawn(env: &BTreeMap<String, String>, logs: &std::path::Path, n: u32) -> Result<common::Engine> {
    let mut env = env.clone();
    env.insert(
        "LAZYVIEW_SERVER_ID".into(),
        (1_000_000 + (rand::random::<u32>() % 1_000_000)).to_string(),
    );
    let cfg = Config::from_lookup(|k| env.get(k).cloned()).context("engine config")?;
    common::Engine::spawn(
        cfg,
        format!("pgsrc-e3a#{n}"),
        logs.join(format!("engine-{n}.log")),
    )
}

/// The value of `key` (`name=`) in a log line, up to the next blank or quote.
fn field(line: &str, key: &str) -> Result<String> {
    let at = line
        .find(key)
        .with_context(|| format!("no `{key}` in the log line: {line}"))?;
    Ok(line[at + key.len()..]
        .split([' ', '"'])
        .next()
        .unwrap_or_default()
        .to_string())
}

/// The LSN of a saved cursor's text (`0/1C298628[g=…]`).
fn lsn_of(cursor: &str) -> Result<u64> {
    parse_cursor(cursor.split('[').next().unwrap_or(cursor))
}

fn count_in(path: &std::path::Path, needle: &str) -> Result<usize> {
    let log = std::fs::read_to_string(path)?;
    Ok(log.matches(needle).count())
}
