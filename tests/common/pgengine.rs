//! The engine harness of the PostgreSQL-source engine legs (issue #57, E3a's `pgsrc_engine_build`
//! and E3b's `pgsrc_engine_reads`): a source database of one leg with its publication and instance,
//! lazyview's own tables on a MySQL-family or a PostgreSQL endpoint, and the engine started behind
//! the test hook `LAZYVIEW_TEST_PG_SOURCE=1` with short cadences. Every wait is bounded.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use lazyview::config::Config;
use lazyview::pgsrc::slot::{parse_cursor, slot_name};
use mysql_async::prelude::*;
use tokio_postgres::Client;

use super::pg::{connect, qid};
use super::pgsrc::Source;

/// What every bounded wait of these legs allows: a first build of a few rows and its swap are well
/// under a second at the cadences below, so this only ends a run that is not moving at all.
pub const BOUND: Duration = Duration::from_secs(90);

// ---------------------------------------------------------------------------------------------
// The source
// ---------------------------------------------------------------------------------------------

/// A source database of one leg: the database and the schema of one name (the engine reads in
/// the schema its DSN names), the leg's publication and instance, and a session in the schema.
pub struct SrcDb {
    pub flavor: String,
    pub name: String,
    pub dsn: String,
    pub client: Client,
    pub publication: String,
    pub instance: String,
    pub slot: String,
}

impl SrcDb {
    pub async fn create(source: &Source, tag: &str) -> Result<Self> {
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
        let dsn = super::dsn_with_db(&source.base_dsn, &name);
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

    pub async fn exec(&self, statements: &[&str]) -> Result<()> {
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
    pub async fn publish(&self, tables: &[&str]) -> Result<()> {
        for t in tables {
            if *t != "plain_ident" {
                self.exec(&[&format!("ALTER TABLE {t} REPLICA IDENTITY FULL")])
                    .await?;
            }
        }
        // PostgreSQL 18 refuses an UPDATE or DELETE of a table whose replica identity holds a
        // generated column the publication does not publish ("Replica identity must not contain
        // unpublished generated columns"), and REPLICA IDENTITY FULL holds every column. So on a
        // server whose publications can publish stored generated columns (`pubgencols`), the leg's
        // publication does, as a DBA's has to. A server without the option (17) never publishes
        // them and never refuses for them. Asked of the catalog: a capability, not a version.
        let gencols: bool = self
            .client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute \
                 WHERE attrelid = 'pg_catalog.pg_publication'::pg_catalog.regclass \
                 AND attname = 'pubgencols' AND NOT attisdropped)",
                &[],
            )
            .await?
            .try_get(0)?;
        let with = if gencols {
            "publish = 'insert,update,delete,truncate', publish_generated_columns = stored"
        } else {
            "publish = 'insert,update,delete,truncate'"
        };
        self.exec(&[&format!(
            "CREATE PUBLICATION {} FOR TABLE {} WITH ({with})",
            qid(&self.publication),
            tables.join(", ")
        )])
        .await
    }

    pub async fn slot_count(&self) -> Result<i64> {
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
    pub async fn text_rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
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
    /// read as text, by position, compared as sorted lists (a duplicated or a lost row differs).
    pub async fn same_rows(&self, oracle: &str, view: &str, cols: &str) -> Result<()> {
        let cols: Vec<&str> = cols.split(", ").collect();
        let names: Vec<String> = (1..=cols.len()).map(|i| format!("c{i}")).collect();
        let mut want = self
            .text_rows(&format!(
                "SELECT {} FROM ({oracle}) AS o({})",
                names
                    .iter()
                    .map(|c| format!("o.{c}::text"))
                    .collect::<Vec<_>>()
                    .join(", "),
                names.join(", ")
            ))
            .await?;
        let mut got = self
            .text_rows(&format!(
                "SELECT {} FROM {}.{}",
                cols.iter()
                    .map(|c| format!("({c})::text"))
                    .collect::<Vec<_>>()
                    .join(", "),
                qid(&self.name),
                qid(view)
            ))
            .await?;
        want.sort();
        got.sort();
        if want.is_empty() || got != want {
            bail!(
                "[{}] {view} holds {got:?}, the source answers {want:?}",
                self.flavor
            );
        }
        Ok(())
    }

    pub async fn has_primary_key(&self, view: &str) -> Result<bool> {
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
    pub async fn drop(self, source: &Source) -> Result<()> {
        let me = &self;
        super::wait_until("the leg's slot to be dropped", BOUND, || async move {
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
pub async fn finish(r: Result<()>, src: SrcDb, source: &Source) -> Result<()> {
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
pub fn mysql_meta_server(test: &str) -> Option<String> {
    match super::servers().and_then(|s| s.into_iter().next()) {
        Some(s) => Some(s.base_dsn),
        None => {
            super::skip_scenario(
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
pub struct MyMeta {
    pub my: mysql_async::Conn,
    pub dsn: String,
    pub schema: String,
    pub defs: String,
}

impl MyMeta {
    pub async fn create(base_dsn: &str, schema: &str) -> Result<Self> {
        let defs = format!("{schema}_defs");
        let mut admin = mysql_async::Conn::from_url(base_dsn).await?;
        admin
            .query_drop(format!("CREATE DATABASE `{schema}`"))
            .await?;
        admin
            .query_drop(format!("CREATE DATABASE `{defs}`"))
            .await?;
        drop(admin);
        let dsn = super::dsn_with_db(base_dsn, schema);
        let mut my = mysql_async::Conn::from_url(dsn.as_str()).await?;
        lazyview::meta::ensure(&mut my, schema, &defs).await?;
        Ok(MyMeta {
            my,
            dsn,
            schema: schema.to_string(),
            defs,
        })
    }

    pub fn env_meta_dsn(&self) -> String {
        self.dsn.clone()
    }

    pub async fn define(&self, definition: &str) -> Result<()> {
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
    pub async fn wait_state(
        &self,
        eng: &mut super::Engine,
        view: &str,
        want: &str,
    ) -> Result<String> {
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
        super::wait_until(&format!("{view} to read `{want}`"), BOUND, || {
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

    pub async fn saved_cursor(&self, instance: &str) -> Result<String> {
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

    pub async fn drop(mut self) {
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
pub struct PgMeta {
    pub name: String,
    pub dsn: String,
    pub defs: String,
    pub client: Client,
}

impl PgMeta {
    pub async fn create(source: &Source) -> Result<Self> {
        let suffix: String = (0..6)
            .map(|_| (b'a' + rand::random::<u8>() % 26) as char)
            .collect();
        let name = format!("lvt_e3ameta_{suffix}");
        let admin = connect(&source.base_dsn).await?;
        admin
            .batch_execute(&format!("CREATE DATABASE {}", qid(&name)))
            .await?;
        drop(admin);
        let dsn = super::dsn_with_db(&source.base_dsn, &name);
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

    pub async fn define(&self, definition: &str) -> Result<()> {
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

    pub async fn wait_ready(&self, eng: &mut super::Engine, view: &str) -> Result<()> {
        let sql = format!(
            "SELECT state::text FROM {}._lazyview_state WHERE name = $1 AND target = 'source'",
            qid(&self.name)
        );
        super::wait_until(&format!("{view} to be ready"), BOUND, || {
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

    pub async fn saved_cursor(&self, instance: &str) -> Result<String> {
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

    pub async fn drop(self, source: &Source) {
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
pub fn engine_env(src: &SrcDb, meta_dsn: &str, defs: &str) -> BTreeMap<String, String> {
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

pub fn logs_dir(src: &SrcDb) -> Result<std::path::PathBuf> {
    let logs = super::logs_root().join(&src.name);
    std::fs::create_dir_all(&logs)?;
    Ok(logs)
}

pub fn spawn(
    env: &BTreeMap<String, String>,
    logs: &std::path::Path,
    n: u32,
) -> Result<super::Engine> {
    let mut env = env.clone();
    env.insert(
        "LAZYVIEW_SERVER_ID".into(),
        (1_000_000 + (rand::random::<u32>() % 1_000_000)).to_string(),
    );
    let cfg = Config::from_lookup(|k| env.get(k).cloned()).context("engine config")?;
    super::Engine::spawn(
        cfg,
        format!("pgsrc-engine#{n}"),
        logs.join(format!("engine-{n}.log")),
    )
}

/// The value of `key` (`name=`) in a log line, up to the next blank or quote.
pub fn field(line: &str, key: &str) -> Result<String> {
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
pub fn lsn_of(cursor: &str) -> Result<u64> {
    parse_cursor(cursor.split('[').next().unwrap_or(cursor))
}

pub fn count_in(path: &std::path::Path, needle: &str) -> Result<usize> {
    let log = std::fs::read_to_string(path)?;
    Ok(log.matches(needle).count())
}

// ---------------------------------------------------------------------------------------------
// Waits on the views
// ---------------------------------------------------------------------------------------------

/// The view's `/stats`, failing when the engine does not list it.
pub fn stats(eng: &super::Engine, src: &SrcDb, view: &str) -> Result<super::ViewStats> {
    eng.view_stats_in(&src.name, view)
        .with_context(|| format!("view `{view}` is not listed in /stats"))
}

/// Waits (bounded) until the view's `/stats` satisfies `ok`, and answers them.
pub async fn wait_stats(
    eng: &mut super::Engine,
    src: &SrcDb,
    view: &str,
    ok: impl Fn(&super::ViewStats) -> bool,
) -> Result<super::ViewStats> {
    let ok = &ok;
    super::wait_until(&format!("{view}'s /stats"), BOUND, || {
        let alive = eng.check_alive();
        let st = eng.view_stats_in(&src.name, view);
        async move {
            alive?;
            Ok(st.as_ref().is_some_and(ok))
        }
    })
    .await?;
    stats(eng, src, view)
}

/// Waits until every view of `views` holds its oracle's rows.
pub async fn all_same(
    eng: &mut super::Engine,
    src: &SrcDb,
    views: &[(&str, &str, &str, &str)],
) -> Result<()> {
    for (name, _, oracle, cols) in views {
        wait_same(eng, src, oracle, name, cols).await?;
    }
    Ok(())
}

/// Waits (bounded, on the condition) until the view's table holds exactly the rows `oracle`
/// answers on the source: both read as text, by position, compared as sorted lists (a multiset, so
/// a duplicated or a lost row is a difference). The session reads in UTC, as the engine's do.
pub async fn wait_same(
    eng: &mut super::Engine,
    src: &SrcDb,
    oracle: &str,
    view: &str,
    cols: &str,
) -> Result<()> {
    let cols: Vec<&str> = cols.split(", ").collect();
    let want_sql = format!(
        "SELECT {} FROM ({oracle}) AS o({})",
        (1..=cols.len())
            .map(|i| format!("o.c{i}::text"))
            .collect::<Vec<_>>()
            .join(", "),
        (1..=cols.len())
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let got_sql = format!(
        "SELECT {} FROM {}.{}",
        cols.iter()
            .map(|c| format!("({c})::text"))
            .collect::<Vec<_>>()
            .join(", "),
        qid(&src.name),
        qid(view)
    );
    src.exec(&["SET TimeZone = 'UTC'"]).await?;
    type Rows = Vec<Vec<Option<String>>>;
    let last: std::sync::Mutex<(Rows, Rows)> = Default::default();
    let r = super::wait_until(&format!("{view} to hold the source's rows"), BOUND, || {
        let alive = eng.check_alive();
        let (want_sql, got_sql, last) = (&want_sql, &got_sql, &last);
        async move {
            alive?;
            let mut want = src.text_rows(want_sql).await?;
            let mut got = src.text_rows(got_sql).await?;
            want.sort();
            got.sort();
            let same = want == got;
            *last.lock().expect("one leg's own lock") = (want, got);
            Ok(same)
        }
    })
    .await;
    if let Err(e) = r {
        let (want, got) = last.into_inner().expect("one leg's own lock");
        bail!(
            "[{}] {view} holds {got:?}, the source answers {want:?}: {e:#}",
            src.flavor
        );
    }
    Ok(())
}
