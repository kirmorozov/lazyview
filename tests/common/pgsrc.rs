//! PostgreSQL as a *source* (issue #57, PR S5a): the harness side.
//!
//! The sibling of [`super::pg`], which is the harness for PostgreSQL as a *target*. Three lists,
//! three jobs, and the names never cross: the MySQL-family sources come from `LAZYVIEW_TEST_DSNS`,
//! the PostgreSQL targets from `LAZYVIEW_TEST_PG_DSNS`, and the PostgreSQL SOURCES from
//! [`SOURCE_VARS`], read in that order — the dedicated name first, then the one the grid publishes
//! today. Which variable supplied the servers is printed once per run, because a leg that silently
//! read the target list would look like a PostgreSQL-source leg while pointing at a server nobody
//! chose for it: the confusion that is the reason a third list exists at all.
//!
//! What a [`Fixture`] guarantees, each item a thing a corpus over a PostgreSQL source cannot work
//! without:
//!
//! - a **fresh `lvt_` schema per test** — the prefix the grants and the leftover cleanup key on
//!   (the same prefix [`super::pg`] uses for a target), with a random suffix, because the grid's
//!   servers are shared by legs running at the same moment;
//! - **`REPLICA IDENTITY FULL` on every table the schema holds**, listed from
//!   `pg_catalog.pg_class` rather than from a hard-coded list — a corpus adds tables, and the one
//!   identity that carries a whole old row (`SourceCaps::old_image`, and D2.6's refusal of
//!   anything else) has to follow them automatically;
//! - **one publication and one slot per schema**: the publication publishes
//!   `insert,update,delete,truncate` (the keyword the connect pre-flight refuses a publication
//!   for leaving out, `src/pgsrc/preflight.rs`), and the slot is made by the product's own
//!   [`lazyview::pgsrc::slot::Slot`], so the harness exercises the same
//!   `pg_create_logical_replication_slot` the reader does instead of re-spelling it. Its name is
//!   always [`lazyview::pgsrc::slot::slot_name`] of the run's instance id;
//! - the **neutral trio** ([`super::workload::NEUTRAL_TABLES`]) as its content, so one seeded
//!   corpus drives both families and the view set of PR S5b reads the same columns either side of
//!   the family seam.
//!
//! Every catalog read here is `pg_catalog.`-qualified and every cell is read with `try_get` (or an
//! exact `Option<T>`): `Row::get` panics on a type or a NULL mismatch, and an unqualified catalog
//! name is shadowable on a session whose `search_path` lazyview never set — which the S2e leg
//! proved is reachable, not hypothetical.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use lazyview::catalog::{Column, TableInfo};
use lazyview::pgsrc::slot::{slot_name, Slot};
use tokio_postgres::Client;

use super::oracle::{self, ViewSpec};
use super::pg::{connect, qid, Col};
use super::workload::{neutral_ddl_pg, NeutralCounts, NeutralRun};
use super::{panic_msg, run_timeout, scaled, skip_scenario, wait_until};

// ---------------------------------------------------------------------------------------------
// The list
// ---------------------------------------------------------------------------------------------

/// The environment variables the PostgreSQL-source list is read from, in priority order.
///
/// `LAZYVIEW_TEST_SOURCE_PG_DSNS` is the dedicated name the plan of 2026-12-11 (§1.9, PR S5a)
/// asks for; `LAZYVIEW_TEST_PG_DSNS` is what `main` names the list today — every `tests/pgsrc_*.rs`
/// leg, `src/livetest.rs` and the `pg17`/`pg18`/`pg19` flavors of the suite script publish *that*
/// one, and this PR's task spec accepts "or what main names it". Reading both, dedicated first,
/// lets a runner separate the two roles (a leg file's `pgsrc_leg_env` hook exports the dedicated
/// name with a different endpoint) without breaking the grid that exists today.
pub const SOURCE_VARS: [&str; 2] = ["LAZYVIEW_TEST_SOURCE_PG_DSNS", "LAZYVIEW_TEST_PG_DSNS"];

/// One PostgreSQL source endpoint as the list names it.
#[derive(Debug, Clone)]
pub struct Server {
    /// Flavor label from the list, e.g. `pg17`.
    pub flavor: String,
    /// DSN as given. Its database IS the source database: a logical slot belongs to one database,
    /// so a fixture creates a schema inside this one rather than a database of its own (which is
    /// what the target-side harness does, [`super::pg::new_pg_db`]).
    pub base_dsn: String,
}

/// One PostgreSQL source endpoint as the SERVER describes it — the capability descriptor of the
/// plan (§7, PR S5a), which is what a suite branches on instead of a version compare.
///
/// The plan names the parse result `PgSource`; here the parse result is [`Server`] and this type
/// is one step later, because none of these fields comes from the list: every one is an answer the
/// server gives, and a descriptor filled in from the text of a DSN is the server-name branch #57's
/// acceptance forbids.
#[derive(Debug, Clone)]
pub struct Source {
    /// Flavor label from the list, e.g. `pg17`.
    pub flavor: String,
    /// DSN as given.
    pub base_dsn: String,
    /// `server_version_num / 10000`: 17, 18, 19. A number read from `pg_catalog.pg_settings`, and
    /// the only version number a suite may look at — and even this is a capability's evidence, not
    /// a name: the flags below decide what a case runs with.
    pub major: u32,
    /// The full `server_version_num` (`170002`), for the line a leg prints about what it ran on.
    pub version_num: u32,
    /// `wal_level` as the server's own `pg_settings` row answers it. A live source needs `logical`;
    /// the connect pre-flight (`src/pgsrc/preflight.rs`) is what refuses a source without it, and
    /// `pgsrc_harness_descriptor_matches_the_server` is what pins that this field is the server's
    /// answer rather than a belief about the compose file.
    pub wal_level: String,
    /// The wide types the corpus writes (`text`, `varchar`, `bytea`) report a toastable storage
    /// class (`x` external or `e` extended) in `pg_catalog.pg_type.typstorage`, so a value of
    /// those is stored out of line and the stream carries it in chunks.
    pub has_toast: bool,
    /// A publication this server creates with `publish = 'insert,update,delete,truncate'` reports
    /// `pubtruncate = true` in `pg_catalog.pg_publication`: a `TRUNCATE` of a published table
    /// reaches the stream as a record of its own (the flag `check_publication` refuses a
    /// publication for lacking).
    pub publication_truncate: bool,
}

impl Source {
    /// A fresh session on the source's own database: a read that must not see anything this
    /// fixture's session may still hold, the way the other pgsrc suites read a catalog row.
    pub async fn client(&self) -> Result<Client> {
        connect(&self.base_dsn)
            .await
            .with_context(|| format!("[{}] connecting to the PostgreSQL source", self.flavor))
    }

    /// One line for the log: what this endpoint answered. It is the evidence a green leg would
    /// otherwise leave as the word `ok`.
    pub fn describe(&self) -> String {
        format!(
            "{}: major {}, server_version_num {}, wal_level {}, toast {}, publish-truncate {}",
            self.flavor,
            self.major,
            self.version_num,
            self.wal_level,
            self.has_toast,
            self.publication_truncate
        )
    }

    /// The capability gate PR S5b's suites use instead of `if pg`: when `have` is false the case is
    /// *skipped with a printed reason*, so a capability that is off on one major is never a silent
    /// pass and never a version compare. Returns true when the caller must return.
    ///
    /// `#[allow(dead_code)]`: the first callers are the five suites of PR S5b
    /// (`breakdown.md` §7's capability-flag rule) — the harness lands one PR ahead of the corpus
    /// that needs it, and that corpus is S5b's own deliverable.
    #[allow(dead_code)] // wired by PR S5b (breakdown.md §7): types/values/visibility/rename + oracle
    pub fn skip_without(&self, test: &str, cap: &str, have: bool) -> bool {
        if have {
            return false;
        }
        skip_scenario(
            test,
            &format!("[{}] the server lacks the capability {cap}", self.flavor),
        );
        true
    }
}

/// The variable that supplied the list, when one is published. Entries are comma separated and
/// optionally `name=dsn`; an entry with no `=`, or one whose left side holds `://`, is a bare DSN.
fn list_text() -> Option<(&'static str, String)> {
    SOURCE_VARS
        .iter()
        .map(|v| (*v, std::env::var(*v).ok()))
        .find_map(|(v, raw)| {
            let raw = raw?;
            raw.split(',')
                .any(|p| !p.trim().is_empty())
                .then_some((v, raw))
        })
}

/// The endpoints the source list publishes, or `None` when neither [`SOURCE_VARS`] is set. This is
/// the parse only — no server is asked anything, so a leg can decide with it before it opens a
/// connection. The capability fields are the server's answer, so they live on [`Source`], which
/// [`servers_or_skip`] fills.
pub fn pgsrc_servers() -> Option<Vec<Server>> {
    let (_, raw) = list_text()?;
    let mut out = Vec::new();
    for (i, part) in raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .enumerate()
    {
        let (flavor, dsn) = match part.split_once('=') {
            Some((n, d)) if !n.contains("://") => (n.trim().to_string(), d.trim().to_string()),
            _ => (format!("pgsrc{i}"), part.to_string()),
        };
        out.push(Server {
            flavor,
            base_dsn: dsn,
        });
    }
    (!out.is_empty()).then_some(out)
}

/// `LAZYVIEW_TEST_REQUIRE_PG=1`: a listed server that is not there, or a missing opt-in, is a
/// FAILED test and never a printed SKIP (the same switch [`super::pg`] honors, so one env makes
/// both PostgreSQL roles strict).
fn required() -> bool {
    std::env::var("LAZYVIEW_TEST_REQUIRE_PG").is_ok_and(|v| v.trim() == "1")
}

/// One probe per (flavor, DSN) per process: the descriptor's answers do not change while a test
/// binary runs, and probing means a `CREATE PUBLICATION` on a server several legs share.
fn probed() -> &'static Mutex<BTreeMap<(String, String), Source>> {
    static P: OnceLock<Mutex<BTreeMap<(String, String), Source>>> = OnceLock::new();
    P.get_or_init(Default::default)
}

/// The endpoints of a PostgreSQL-source scenario: every listed server that answered its own
/// descriptor, or `None` after printing a SKIP line when nothing is published or nothing is
/// reachable — unless `LAZYVIEW_TEST_REQUIRE_PG=1`, where either is a failure.
///
/// Prints which of [`SOURCE_VARS`] supplied the servers (once per process) and each server's
/// descriptor: the two things a reader needs in order to trust the leg.
pub async fn servers_or_skip(test: &str) -> Option<Vec<Source>> {
    let Some(list) = pgsrc_servers() else {
        if required() {
            panic!(
                "{test}: LAZYVIEW_TEST_REQUIRE_PG=1 but neither {} names a PostgreSQL source",
                SOURCE_VARS.join(" nor ")
            );
        }
        skip_scenario(
            test,
            &format!(
                "no PostgreSQL source ({} unset; LAZYVIEW_TEST_REQUIRE_PG=1 fails instead)",
                SOURCE_VARS.join(", ")
            ),
        );
        return None;
    };
    if let Some((var, _)) = list_text() {
        static PROVENANCE: OnceLock<()> = OnceLock::new();
        if PROVENANCE.set(()).is_ok() {
            eprintln!(
                "PGSRC-SOURCE: the PostgreSQL-source list came from {var} (tried: {}; the \
                 PostgreSQL-target list shares that name when nothing more specific is set)",
                SOURCE_VARS.join(", ")
            );
        }
    }
    let mut out = Vec::new();
    for server in list {
        let key = (server.flavor.clone(), server.base_dsn.clone());
        if let Some(src) = probed().lock().unwrap().get(&key) {
            out.push(src.clone());
            continue;
        }
        match probe(&server).await {
            Ok(src) => {
                println!("[{}/pgsrc] {}", src.flavor, src.describe());
                probed().lock().unwrap().insert(key, src.clone());
                out.push(src);
            }
            Err(e) if required() => panic!(
                "{test}: [{}] LAZYVIEW_TEST_REQUIRE_PG=1 lists a PostgreSQL source that answers \
                 nothing: {e:#}",
                server.flavor
            ),
            Err(e) => skip_scenario(
                test,
                &format!(
                    "[{}] the listed PostgreSQL source is not reachable: {e:#}",
                    server.flavor
                ),
            ),
        }
    }
    (!out.is_empty()).then_some(out)
}

/// The two settings one probe reads, in one statement. Every catalog name is `pg_catalog.`-
/// qualified: a probe runs on a session whose `search_path` lazyview never set, and the S2e leg
/// proved a shadowed `pg_settings` is reachable there (it made the probe answer `wal_level =
/// replica` on a server that runs `logical`).
const SETTINGS_SQL: &str = "SELECT s.name::text, s.setting \
                              FROM pg_catalog.pg_settings s \
                             WHERE s.name IN ('server_version_num', 'wal_level')";
/// The storage classes of the wide types the corpus writes. `typstorage` is `"char"`, hence the
/// `::text`: `Row::get` has no `From` for it and would panic where `try_get` answers an `Err`.
const TOAST_SQL: &str = "SELECT t.typname::text, t.typstorage::text \
                           FROM pg_catalog.pg_type t \
                          WHERE t.typname IN ('text', 'varchar', 'bytea')";

/// One server's descriptor: its own settings, its own storage classes, and its own answer to
/// whether a publication it creates publishes `TRUNCATE`.
async fn probe(server: &Server) -> Result<Source> {
    let client = connect(&server.base_dsn).await.with_context(|| {
        format!(
            "[{}] connecting to probe the PostgreSQL source",
            server.flavor
        )
    })?;

    let settings = read_map(
        &client,
        SETTINGS_SQL,
        "the source's own pg_settings rows",
        "pg_settings.name::text (text; NULL would be no row at all)",
        "pg_settings.setting (text; NULL only for a setting the server never set)",
    )
    .await?;
    let version_num: u32 = settings
        .get("server_version_num")
        .with_context(|| format!("no server_version_num row on {}", server.flavor))?
        .parse()
        .with_context(|| {
            format!(
                "server_version_num {:?} is not a number on {}",
                settings.get("server_version_num"),
                server.flavor
            )
        })?;
    let wal_level = settings
        .get("wal_level")
        .with_context(|| format!("no wal_level row on {}", server.flavor))?
        .clone();

    let storage = read_map(
        &client,
        TOAST_SQL,
        "the storage classes of the wide types",
        "pg_type.typname::text (name cast to text, NOT NULL)",
        "pg_type.typstorage::text (\"char\" cast to text, NOT NULL)",
    )
    .await?;
    // Every wide type has to be toastable for the flag to mean something: a corpus whose `bytea`
    // stays inline is a corpus whose toast path is never driven at all.
    let has_toast = ["text", "varchar", "bytea"]
        .iter()
        .all(|t| storage.get(*t).is_some_and(|c| c == "x" || c == "e"));

    // The `TRUNCATE` half is not a setting, it is what the server does with a publication — so the
    // probe makes one and reads it back, then takes it away again. The name is random because a
    // publication is a cluster-wide object and the grid's servers are shared.
    let probe_pub = format!("lvpub_probe_{:08x}", rand::random::<u32>());
    client
        .batch_execute(&format!(
            "CREATE PUBLICATION {} WITH (publish = 'insert,update,delete,truncate')",
            qid(&probe_pub)
        ))
        .await
        .with_context(|| format!("probing whether {} publishes TRUNCATE", server.flavor))?;
    let read = pub_truncates(&client, &probe_pub).await;
    // The publication goes whether the read worked: a probe that left an object behind on a shared
    // server would be the harness's own leftover, which is what a probe must never be.
    let gone = client
        .batch_execute(&format!("DROP PUBLICATION IF EXISTS {}", qid(&probe_pub)))
        .await;
    let publication_truncate = read?;
    gone.with_context(|| format!("dropping the probe publication {probe_pub}"))?;

    Ok(Source {
        flavor: server.flavor.clone(),
        base_dsn: server.base_dsn.clone(),
        major: version_num / 10000,
        version_num,
        wal_level,
        has_toast,
        publication_truncate,
    })
}

/// One two-column catalog statement into a map, both cells read as `Option<String>` and only the
/// rows that answered both kept: a NULL is a read the harness was not told about, not an answer.
async fn read_map(
    client: &Client,
    sql: &str,
    what: &str,
    name_at: &str,
    value_at: &str,
) -> Result<BTreeMap<String, String>> {
    let rows = client
        .query(sql, &[])
        .await
        .with_context(|| format!("reading {what}"))?;
    let mut out = BTreeMap::new();
    for row in &rows {
        let name: Option<String> = row.try_get(0).context(name_at.to_string())?;
        let value: Option<String> = row.try_get(1).context(value_at.to_string())?;
        if let (Some(n), Some(v)) = (name, value) {
            out.insert(n, v);
        }
    }
    Ok(out)
}

/// The `(data_type, column_type)` pair for a PostgreSQL `format_type` text. The test fixtures use
/// the same map as the catalog loader; an unmapped type is a fixture error, not a guessed kind.
pub fn catalog_types(pg_type: &str) -> Result<(String, String)> {
    let t = pg_type.trim().to_ascii_lowercase();
    let paren = match (t.find('('), t.rfind(')')) {
        (Some(o), Some(c)) if c > o => t[o..=c].to_string(),
        _ => String::new(),
    };
    let base = t.split('(').next().unwrap_or(t.as_str()).trim();
    let plain = |my: &str| Ok((my.to_string(), format!("{my}{paren}")));
    if base.starts_with("timestamp") {
        return if t.ends_with("with time zone") {
            plain("timestamp")
        } else {
            plain("datetime")
        };
    }
    if base.starts_with("time") {
        return plain("time");
    }
    match base {
        "smallint" => plain("smallint"),
        "integer" => plain("integer"),
        "bigint" => plain("bigint"),
        "boolean" => Ok(("tinyint".into(), "tinyint(1)".into())),
        "numeric" | "decimal" => plain("decimal"),
        "real" => Ok(("float".into(), "float".into())),
        "double precision" => Ok(("double".into(), "double".into())),
        "date" => plain("date"),
        "bytea" => Ok(("varbinary".into(), "varbinary".into())),
        "json" | "jsonb" => Ok(("json".into(), "json".into())),
        "character varying" => plain("varchar"),
        "character" => plain("char"),
        "text" | "uuid" => Ok(("text".into(), "text".into())),
        other => bail!("the suite's catalog map has no row for {other:?}"),
    }
}

/// One table as the PostgreSQL catalog loader reads it: `pg_catalog.pg_attribute` supplies the
/// columns and `pg_catalog.pg_index` supplies the primary key.
pub async fn load_table(pg: &Client, schema: &str, name: &str) -> Result<TableInfo> {
    let rows = pg
        .query(
            "SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod)::text, \
                    a.attnotnull \
               FROM pg_catalog.pg_attribute a \
               JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname::text = $1 AND c.relname::text = $2 \
                AND a.attnum > 0 AND NOT a.attisdropped \
              ORDER BY a.attnum",
            &[&schema, &name],
        )
        .await
        .with_context(|| format!("pg_attribute of {schema}.{name}"))?;
    let mut columns = Vec::with_capacity(rows.len());
    for r in &rows {
        let att: Option<String> = r.try_get(0)?;
        let ty: Option<String> = r.try_get(1)?;
        let not_null: Option<bool> = r.try_get(2)?;
        let (att, ty, not_null) = match (att, ty, not_null) {
            (Some(n), Some(t), Some(nn)) => (n, t, nn),
            _ => bail!("{schema}.{name}: a pg_attribute row came back NULL"),
        };
        let (data_type, column_type) = catalog_types(&ty)?;
        let mut col = Column::new(&att, &data_type, &column_type, None, None, None, false);
        col.nullable = !not_null;
        columns.push(col);
    }
    anyhow::ensure!(!columns.is_empty(), "{schema}.{name} has no columns");
    let pk_rows = pg
        .query(
            "SELECT a.attname::text \
               FROM pg_catalog.pg_index i \
               JOIN pg_catalog.pg_class tc ON tc.oid = i.indrelid \
               JOIN pg_catalog.pg_namespace n ON n.oid = tc.relnamespace \
               JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid \
                 AND a.attnum = ANY(i.indkey) \
              WHERE n.nspname::text = $1 AND tc.relname::text = $2 AND i.indisprimary \
              ORDER BY array_position(i.indkey, a.attnum)",
            &[&schema, &name],
        )
        .await
        .with_context(|| format!("pg_index of {schema}.{name}"))?;
    let mut pk = Vec::with_capacity(pk_rows.len());
    for r in &pk_rows {
        let col: Option<String> = r.try_get(0)?;
        pk.push(
            columns
                .iter()
                .position(|c| Some(&c.name) == col.as_ref())
                .with_context(|| {
                    format!("{schema}.{name}: a primary key column outside pg_attribute")
                })?,
        );
    }
    Ok(TableInfo {
        schema: schema.into(),
        name: name.into(),
        columns,
        pk,
        unique_keys: vec![],
        cascades: vec![],
        is_view: false,
        view_bases: vec![],
    })
}

/// `pg_lsn`'s text (`1/C298450`) as the number used by the transport and resume APIs.
pub fn pg_lsn(text: &str) -> Result<u64> {
    let (hi, lo) = text
        .split_once('/')
        .with_context(|| format!("not a pg_lsn: `{text}`"))?;
    let hi = u64::from_str_radix(hi, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    let lo = u64::from_str_radix(lo, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    Ok((hi << 32) | lo)
}

/// Drops a slot, retrying while the server still calls it active. The caller supplies the same
/// bounded server deadline as the suite using the helper.
pub async fn drop_slot(admin: &Client, slot: &str, timeout: Duration) -> Result<()> {
    wait_until(
        &format!("the slot `{slot}` to be droppable"),
        timeout,
        || {
            let admin = &admin;
            let slot = slot.to_string();
            async move {
                Ok(admin
                    .query("SELECT pg_catalog.pg_drop_replication_slot($1)", &[&slot])
                    .await
                    .is_ok())
            }
        },
    )
    .await
}

/// What `pg_catalog.pg_publication` says about one publication's `publish` list. `pubtruncate` is
/// a `bool` and NOT NULL for a row that exists, so the `Option` here is the row's, not the cell's.
async fn pub_truncates(client: &Client, publication: &str) -> Result<bool> {
    let row = client
        .query_opt(
            "SELECT pubtruncate FROM pg_catalog.pg_publication WHERE pubname = $1::text",
            &[&publication.to_string()],
        )
        .await
        .with_context(|| format!("reading {publication} from pg_catalog.pg_publication"))?
        .ok_or_else(|| {
            anyhow!("{publication} is not in pg_catalog.pg_publication: it was just created")
        })?;
    let truncates: Option<bool> = row
        .try_get(0)
        .context("pg_publication.pubtruncate (bool, NOT NULL for a publication that exists)")?;
    truncates.ok_or_else(|| anyhow!("pg_publication.pubtruncate answered NULL for {publication}"))
}

// ---------------------------------------------------------------------------------------------
// The fixture: a schema, its trio, its identity, its publication, its slot
// ---------------------------------------------------------------------------------------------

/// How long teardown waits for the server to say no walsender holds the slot: a closed reader is
/// not yet a gone backend, and `DROP REPLICATION SLOT` refuses an active one (`is active for
/// PID …`) — which would turn a green leg red for a race with the server's own teardown.
const SLOT_RELEASE_WAIT: Duration = Duration::from_secs(30);

/// One test's own PostgreSQL source: a fresh `lvt_` schema holding the neutral trio, every table
/// of it with `REPLICA IDENTITY FULL`, a publication that publishes every change of them including
/// `TRUNCATE`, and this instance's slot — the five things a live corpus over a PostgreSQL source
/// needs before it can write a row.
///
/// Every name carries the run's random suffix (`lvt_<tag>_<6>`, `lvpub_<tag>_<6>`, and
/// [`slot_name`] of the instance id): the plan's `lvpub_<tag>`/`lvslot_<tag>` name a leg's objects
/// for the whole run, and two legs of one name on one shared server is the same collision in
/// another shape.
#[derive(Debug)]
pub struct Fixture {
    /// The endpoint this fixture was created on.
    pub source: Source,
    /// The schema this fixture created (`lvt_` + tag + the run's suffix).
    pub schema: String,
    /// The publication over the schema's tables (the plan's `lvpub_<tag>`, plus the suffix).
    pub publication: String,
    /// The instance id the slot belongs to; [`slot_name`] of it is [`Fixture::slot`].
    pub instance: String,
    /// The slot, made by the product's own [`Slot::create`] and held by no stream until one
    /// attaches. Teardown drops it: nothing here leaves a slot pinning WAL behind.
    pub slot: String,
    dsn: String,
    /// The fixture's session: the corpus writes on it and the fixture reads on it. A read that
    /// must not be this session's own view opens a new one ([`Source::client`]).
    client: Client,
}

impl Fixture {
    /// Creates the schema, the trio, the identities, the publication and the slot on `source`.
    ///
    /// `tag` names the objects for whoever reads a leftover: `[a-z0-9_]`, at most 20 bytes, so the
    /// schema and the slot stay inside what the server and [`slot_name`] accept.
    pub async fn create(source: &Source, tag: &str) -> Result<Fixture> {
        let tag = checked_tag(tag)?;
        let suffix = format!("{:06x}", rand::random::<u32>() & 0xff_ffff);
        let schema = format!("lvt_{tag}_{suffix}");
        let publication = format!("lvpub_{tag}_{suffix}");
        let instance = format!("{tag}{suffix}");
        let slot = slot_name(&instance);
        // Every object this function can make is named BEFORE any of them is made, and the names
        // survive a failed step: a fixture that died halfway would otherwise leave its schema, its
        // publication and — the one that costs every other leg on this shared server — its slot
        // pinning WAL behind it, invisible until the disk fills. [`Teardown`] is idempotent, so
        // running it when nothing was created yet is not an error either.
        let cleanup = Teardown {
            dsn: source.base_dsn.clone(),
            schema: schema.clone(),
            publication: publication.clone(),
            slot: slot.clone(),
        };
        let client = source.client().await?;
        match Self::build(client, source, &schema, &publication, &slot).await {
            Ok(client) => Ok(Fixture {
                source: source.clone(),
                schema,
                publication,
                instance,
                slot,
                dsn: source.base_dsn.clone(),
                client,
            }),
            Err(e) => match cleanup.run().await {
                // The build's error is the one the caller needs; the cleanup's only explains why a
                // leftover survived it, so it rides along as context rather than replacing it.
                Ok(()) => Err(e),
                Err(gone) => Err(e.context(format!(
                    "and the half-built fixture's own cleanup failed too: {gone:#}"
                ))),
            },
        }
    }

    /// The objects, in the order that can be undone: schema, the trio, the identities, the
    /// publication, the slot. Split out of [`Fixture::create`] so one caller can roll all of it
    /// back; hands the session back because the fixture keeps using it.
    async fn build(
        client: Client,
        source: &Source,
        schema: &str,
        publication: &str,
        slot: &str,
    ) -> Result<Client> {
        client
            .batch_execute(&format!("CREATE SCHEMA {}", qid(schema)))
            .await
            .with_context(|| format!("CREATE SCHEMA {schema} on {}", source.flavor))?;
        // The corpus writes unqualified names (`INSERT INTO entities …`), the way the MySQL side of
        // the harness writes unqualified names inside the schema its `Db` created: the session's
        // path decides which schema those names mean, so the fixture sets it once, here. It also
        // decides what an oracle view's `SELECT` resolves against at `CREATE VIEW` time, which is
        // why it is set before a single table exists rather than on demand.
        client
            .batch_execute(&format!("SET search_path TO {}", qid(schema)))
            .await
            .with_context(|| format!("SET search_path TO {schema}"))?;
        for stmt in neutral_ddl_pg(schema) {
            client
                .execute(&stmt, &[])
                .await
                .with_context(|| format!("creating the trio of {schema} on {}", source.flavor))?;
        }

        // `REPLICA IDENTITY FULL` on EVERY table the schema holds, from the catalog: a table a
        // later corpus adds is covered without anyone editing this loop, and
        // `pgsrc_harness_trio_carries_the_full_old_image` asks the server the same question after
        // it, so the loop cannot quietly rot into a comment.
        let tables = table_names(&client, schema)
            .await
            .with_context(|| format!("listing the tables of {schema}"))?;
        if tables.is_empty() {
            bail!("{schema} holds no table after the trio's DDL ran: nothing would stream");
        }
        for t in &tables {
            client
                .execute(
                    &format!(
                        "ALTER TABLE {}.{} REPLICA IDENTITY FULL",
                        qid(schema),
                        qid(t)
                    ),
                    &[],
                )
                .await
                .with_context(|| format!("REPLICA IDENTITY FULL on {schema}.{t}"))?;
        }

        // One publication for the schema's tables, spelled out: `FOR ALL TABLES` would be
        // cluster-wide state another leg's table joins without either leg asking for it.
        let list = tables
            .iter()
            .map(|t| format!("{}.{}", qid(schema), qid(t)))
            .collect::<Vec<_>>()
            .join(", ");
        client
            .batch_execute(&format!(
                "CREATE PUBLICATION {} FOR TABLE {} WITH (publish = \
                 'insert,update,delete,truncate')",
                qid(publication),
                list
            ))
            .await
            .with_context(|| format!("CREATE PUBLICATION {publication} for {schema}"))?;

        // The slot, through the product's own statement: `pg_create_logical_replication_slot` with
        // no snapshot and `failover => true` (`src/pgsrc/slot.rs`). The harness does not spell that
        // SQL, so the harness's own legs exercise the same statement the reader does.
        let handle =
            Slot::named(client, slot).with_context(|| format!("the harness slot name {slot}"))?;
        // The position it starts from (the function's `lsn`): the reader of PR S5b decides what it
        // is worth, a fixture only needs the slot to exist.
        let _at = handle
            .create()
            .await
            .with_context(|| format!("creating the harness slot {slot} on {}", source.flavor))?;
        Ok(handle.into_client())
    }

    /// The fixture's own session (the corpus writes on it).
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// The fixture's own session, mutably: [`run_batches`]'s round is a `Client::transaction`
    /// and tokio-postgres takes `&mut self` for a transaction, which is the only reason a test ever
    /// needs more than the shared borrow above.
    pub fn client_mut(&mut self) -> &mut Client {
        &mut self.client
    }

    /// A fresh session on the source's database, for a read that must not be this session's view
    /// of its own state.
    pub async fn fresh_client(&self) -> Result<Client> {
        connect(&self.dsn)
            .await
            .with_context(|| format!("[{}] fresh session on the source", self.source.flavor))
    }

    /// Any statement(s) the test itself needs outside the corpus (an extra table, an `ALTER`).
    pub async fn execute(&self, stmts: &[&str]) -> Result<()> {
        for stmt in stmts {
            self.client
                .batch_execute(stmt)
                .await
                .with_context(|| format!("fixture statement failed: {}", clip(stmt)))?;
        }
        Ok(())
    }

    /// The tables the schema holds, as the server's catalog names them.
    pub async fn tables(&self) -> Result<Vec<String>> {
        table_names(&self.client, &self.schema).await
    }

    /// `relreplident` per table, straight from `pg_catalog.pg_class`: `f` is the whole old row.
    /// This is the fixture's own claim, so its self-test compares against this and not a constant.
    pub async fn replica_identities(&self) -> Result<BTreeMap<String, String>> {
        let rows = self
            .client
            .query(
                "SELECT c.relname::text, c.relreplident::text \
                   FROM pg_catalog.pg_class c \
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                  WHERE n.nspname = $1 AND c.relkind = 'r' \
                  ORDER BY c.relname::text",
                &[&self.schema.clone()],
            )
            .await
            .with_context(|| {
                format!(
                    "reading relreplident for {}/{}",
                    self.source.flavor, self.schema
                )
            })?;
        let mut out = BTreeMap::new();
        for row in &rows {
            let name: Option<String> = row
                .try_get(0)
                .context("pg_class.relname::text (name cast to text, NOT NULL)")?;
            let ident: Option<String> = row
                .try_get(1)
                .context("pg_class.relreplident::text (\"char\" cast to text, NOT NULL)")?;
            if let (Some(n), Some(i)) = (name, ident) {
                out.insert(n, i);
            }
        }
        Ok(out)
    }

    /// What the trio holds, counted by the server (`count(*)::bigint`) — never the harness's own
    /// bookkeeping, which [`NeutralRun`] keeps and a suite compares against this.
    pub async fn counts(&self) -> Result<NeutralCounts> {
        Ok(NeutralCounts {
            entities: self.count("entities").await?,
            items: self.count("items").await?,
            links: self.count("links").await?,
        })
    }

    async fn count(&self, table: &str) -> Result<i64> {
        let sql = format!(
            "SELECT count(*)::bigint FROM {}.{}",
            qid(&self.schema),
            qid(table)
        );
        let rows = self
            .client
            .query(sql.as_str(), &[])
            .await
            .with_context(|| format!("counting {}.{}", self.schema, table))?;
        let row = rows
            .first()
            .ok_or_else(|| anyhow!("count(*) answered no row for {}", table))?;
        row.try_get::<_, i64>(0)
            .with_context(|| format!("count(*) of {}.{table} (bigint, NOT NULL)", self.schema))
    }

    /// Waits until the server reports no walsender on this fixture's slot — on a fresh session per
    /// poll, the way the other pgsrc suites wait for a catalog row, so the poll cannot read an
    /// answer its own backend cached — and then drops the slot. `false` when it was already gone.
    pub async fn drop_slot(&self) -> Result<bool> {
        Teardown::of(self)
            .drop_slot(self.fresh_client().await?)
            .await
    }

    /// The three names this fixture's teardown needs, as a value that does not own the session.
    /// [`with_fixture`] keeps one OUTSIDE the case's task, which is what makes "a case that failed
    /// still tears down" a property of the harness rather than of each test.
    pub fn teardown_handle(&self) -> Teardown {
        Teardown::of(self)
    }

    /// Takes the fixture's objects away: the publication, the slot, then the schema and everything
    /// in it. Every step is idempotent (`IF EXISTS`, and [`Slot::drop`] answers `false` for a slot
    /// that is not there), so a teardown that runs twice — the shape of a leg that asserts only
    /// after collecting its failures — is not an error.
    ///
    /// The order is the one that cannot fail halfway: a publication is a cluster-wide object `DROP
    /// SCHEMA … CASCADE` does not own, and a slot outlives every session, so both go by name
    /// before the schema they point into disappears. The first error is what the caller sees.
    ///
    /// A case that does not reach here still gets its teardown: [`with_fixture`] runs
    /// [`Teardown::run`] on the names it took before the case started.
    pub async fn teardown(self) -> Result<()> {
        let t = Teardown::of(&self);
        let gone = t.run_with(&self.client).await;
        drop(self.client);
        gone
    }
}

/// The three objects one fixture made, as names plus the endpoint they live on: everything a
/// teardown needs, held by someone OTHER than the code that can fail.
///
/// This type exists because of one sentence in `scripts/pgsrc-legs.d/24-harness-selftest.sh`: a
/// leaked slot pins WAL for every other leg on that server. A test that asserts and only then
/// calls `Fixture::teardown` does not honour that sentence — the assert panics and the teardown is
/// never reached — and a case that panics inside a task takes its connection down with it. So the
/// names are copied out before the case runs, and the drops are driven from outside it, by
/// [`with_fixture`]. Every step is idempotent, so calling this twice, or after a build that made
/// nothing, is not an error.
#[derive(Debug, Clone)]
pub struct Teardown {
    /// The endpoint to reconnect to: a teardown must not depend on a session the failing case may
    /// still be holding (or have unwound).
    dsn: String,
    /// The schema to drop `CASCADE` — everything the case created lives inside it.
    pub schema: String,
    /// The publication to drop by name: a cluster-wide object `DROP SCHEMA … CASCADE` does not own.
    pub publication: String,
    /// The slot to drop by name, after the server reports no walsender on it.
    pub slot: String,
}

impl Teardown {
    fn of(fx: &Fixture) -> Teardown {
        Teardown {
            dsn: fx.dsn.clone(),
            schema: fx.schema.clone(),
            publication: fx.publication.clone(),
            slot: fx.slot.clone(),
        }
    }

    /// The three drops on a session of this call's own: what [`with_fixture`] and
    /// [`Fixture::create`]'s rollback run, since neither has the fixture's session to borrow.
    pub async fn run(&self) -> Result<()> {
        let client = connect(&self.dsn)
            .await
            .with_context(|| format!("a session to tear down {} on the source", self.schema))?;
        self.run_with(&client).await
    }

    /// The three drops on a session the caller owns (the fixture's own, for [`Fixture::teardown`]).
    /// The first error is what the caller sees; the others are not lost, they are the reason the
    /// first one happened and the message names the object each step was about.
    async fn run_with(&self, client: &Client) -> Result<()> {
        let mut first: Option<anyhow::Error> = None;
        if let Err(e) = client
            .batch_execute(&format!(
                "DROP PUBLICATION IF EXISTS {}",
                qid(&self.publication)
            ))
            .await
            .with_context(|| format!("dropping the publication {}", self.publication))
        {
            first = Some(e);
        }
        // The slot needs the session for `Slot::named`, which takes it; one more is cheap and the
        // caller's stays usable for the schema below.
        match self.reopen().await {
            Ok(own) => {
                if let Err(e) = self
                    .drop_slot(own)
                    .await
                    .context("dropping the harness slot during teardown")
                {
                    if first.is_none() {
                        first = Some(e);
                    }
                }
            }
            Err(e) => {
                if first.is_none() {
                    first = Some(e);
                }
            }
        }
        if let Err(e) = client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {} CASCADE",
                qid(&self.schema)
            ))
            .await
            .with_context(|| format!("dropping the schema {}", self.schema))
        {
            if first.is_none() {
                first = Some(e);
            }
        }
        first.map_or(Ok(()), Err)
    }

    async fn reopen(&self) -> Result<Client> {
        connect(&self.dsn)
            .await
            .with_context(|| format!("a session to drop the slot {}", self.slot))
    }

    /// Waits until the server reports no walsender on this slot — on a fresh session per poll, the
    /// way the other pgsrc suites wait for a catalog row, so the poll cannot read an answer its own
    /// backend cached — and then drops it through the product's own [`Slot`]. `false` when it was
    /// already gone.
    async fn drop_slot(&self, client: Client) -> Result<bool> {
        let (dsn, slot) = (self.dsn.clone(), self.slot.clone());
        wait_until(
            "the server stops reporting a walsender on the harness slot",
            SLOT_RELEASE_WAIT,
            || {
                let (dsn, slot) = (dsn.clone(), slot.clone());
                async move {
                    let c = connect(&dsn).await.map_err(|e| {
                        anyhow!("a session to read the slot's active column: {e:#}")
                    })?;
                    let row = c
                        .query_one(
                            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_replication_slots \
                              WHERE slot_name = $1::text AND active",
                            &[&slot],
                        )
                        .await
                        .map_err(|e| anyhow!("reading the slot's active column: {e:#}"))?;
                    let active: i64 = row
                        .try_get(0)
                        .map_err(|e| anyhow!("the count of active walsenders: {e:#}"))?;
                    Ok(active == 0)
                }
            },
        )
        .await?;
        let handle =
            Slot::named(client, &slot).with_context(|| format!("the harness slot name {slot}"))?;
        let dropped = handle
            .drop()
            .await
            .with_context(|| format!("dropping the harness slot {slot}"))?;
        drop(handle.into_client());
        Ok(dropped)
    }
}

/// The tag rule: the schema, the publication and the slot all embed it, and [`slot_name`] would
/// flatten anything outside `[a-z0-9_]` into `_` (and add a discriminator) — fine for an
/// operator's id, noise for a harness's.
fn checked_tag(tag: &str) -> Result<String> {
    let ok = !tag.is_empty()
        && tag.len() <= 20
        && tag
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if !ok {
        bail!(
            "the fixture tag {tag:?} is not [a-z0-9_] of at most 20 bytes: it names the schema, \
             the publication and the slot of this test"
        );
    }
    Ok(tag.to_string())
}

/// The ordinary tables of one schema, from `pg_catalog` (`relkind = 'r'`: the trio is plain
/// tables, and a partitioned root the pre-flight refuses anyway is not one).
async fn table_names(client: &Client, schema: &str) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT c.relname::text \
               FROM pg_catalog.pg_class c \
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname = $1 AND c.relkind = 'r' \
              ORDER BY c.relname::text",
            &[&schema.to_string()],
        )
        .await
        .with_context(|| format!("listing the tables of {schema}"))?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let name: Option<String> = row
            .try_get(0)
            .context("pg_class.relname::text (name cast to text, NOT NULL)")?;
        out.push(name.ok_or_else(|| anyhow!("pg_class.relname answered NULL"))?);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// The trio, read: columns, cells, oracle
// ---------------------------------------------------------------------------------------------

/// The columns of one table of a schema, as `(name, format_type)` in declaration order: what the
/// corpus, the oracle and the drift pin all read. The catalog half lives with the oracle
/// ([`oracle::pg_columns`]) because both sides of the family seam read it the same way.
pub async fn columns(client: &Client, schema: &str, table: &str) -> Result<Vec<Col>> {
    oracle::pg_columns(client, schema, table).await
}

/// Reads a table (or a view) of a schema into the oracle's [`oracle::Table`], through the same
/// PostgreSQL type map the TARGET side uses ([`super::pg::normalize_pg`]) so a cell means one
/// thing on either side of the family seam.
pub async fn fetch(client: &Client, schema: &str, table: &str) -> Result<oracle::Table> {
    oracle::fetch_pg(client, schema, table).await
}

/// Creates the oracle view of `spec` inside `schema` — the PostgreSQL spelling of
/// [`oracle::install_oracle`]: a schema-qualified name instead of a backticked one, the same
/// `SELECT` text.
pub async fn install_oracle(client: &Client, schema: &str, spec: &ViewSpec) -> Result<()> {
    oracle::install_oracle_pg(client, schema, spec).await
}

/// Reads that oracle view back, as bytes the MySQL-side oracle would have produced.
pub async fn fetch_oracle(client: &Client, schema: &str, spec: &ViewSpec) -> Result<oracle::Table> {
    oracle::fetch_oracle_pg(client, schema, spec).await
}

// ---------------------------------------------------------------------------------------------
// The corpus
// ---------------------------------------------------------------------------------------------

/// Writes `rounds` rounds of the neutral trio, each round in ONE transaction, and returns the
/// number of row-level operations the corpus performed — cascade rows included, as
/// [`super::workload::NeutralBatch::row_ops`] counts them, which is the number of rows the stream
/// then has to carry and what a suite compares with what it decoded.
///
/// `rows` is the round's target size (a suite passes [`scaled`] of its own choice); the generator
/// gives every table at least one row either way. `run` carries the seed, so the same seed writes
/// the same rows on every major of the grid.
pub async fn run_batches(
    client: &mut Client,
    run: &mut NeutralRun,
    rounds: usize,
    rows: usize,
) -> Result<usize> {
    let mut total = 0usize;
    for _ in 0..rounds {
        let batch = run.round(rows);
        write_batch(client, &batch.stmts).await?;
        total += batch.row_ops;
    }
    Ok(total)
}

/// One round's statements in one transaction: for a PostgreSQL source the stream's `Begin`/`Commit`
/// records ARE the transaction boundary, so a corpus that wrote each statement in its own
/// transaction would exercise a shape no engine ever sees.
async fn write_batch(client: &mut Client, stmts: &[String]) -> Result<()> {
    let tx = client
        .transaction()
        .await
        .context("opening the round's transaction")?;
    for stmt in stmts {
        tx.execute(stmt.as_str(), &[])
            .await
            .with_context(|| format!("corpus statement failed: {}", clip(stmt)))?;
    }
    tx.commit().await.context("committing the round")?;
    Ok(())
}

/// The trio's table names, for a suite that wants them without reaching into the workload module.
pub const TABLES: [&str; 3] = super::workload::NEUTRAL_TABLES;

/// `scaled(n)`, re-exported so a PostgreSQL-source suite reads one harness for its sizes.
pub fn rows(n: usize) -> usize {
    scaled(n)
}

/// Writes `rounds` rounds into a fixture created for `source` and hands both back: the shape most
/// of PR S5b's suites start from ("some seeded rows on every table, then read what the server
/// holds").
///
/// `#[allow(dead_code)]`: the callers are PR S5b's five suites (`breakdown.md` §7), the PR this
/// harness is the prerequisite of.
#[allow(dead_code)] // wired by PR S5b (breakdown.md §7): the five PG-source suites
pub async fn seed_trio(source: &Source, tag: &str, rounds: usize) -> Result<(Fixture, usize)> {
    let mut fx = Fixture::create(source, tag).await?;
    let ops = run_batches(
        fx.client_mut(),
        &mut NeutralRun::new(super::base_seed()),
        rounds,
        scaled(40),
    )
    .await?;
    Ok((fx, ops))
}

/// Runs one case against a fresh fixture and guarantees the part every test used to promise by hand:
/// **the objects go away whether the case passed, failed, or panicked.**
///
/// The three sentences that made this function exist:
///
/// - `scripts/pgsrc-legs.d/24-harness-selftest.sh` promised that a failing leg "leaves no schema,
///   publication or slot behind". A test that asserts and then calls [`Fixture::teardown`] breaks
///   that promise on exactly the run where it matters: the assertion panics, the teardown line is
///   never reached, and a slot left on a server the whole grid shares pins WAL for every other leg.
/// - The two `scenario_pg` cases wrapped their body and then asked `body?` — which handles an
///   `Err`, not a panic, so an `assert!` inside them leaked the same way.
/// - S5b's five suites are going to be built on this shape, so it is worth having one place where
///   the guarantee is real and one test that falsifies it
///   (`pgsrc_harness_a_failed_case_leaves_nothing_behind`).
///
/// The mechanism is the same one [`scenario_pg`] uses for a case that panics: the case runs in a
/// task of its own, and [`Teardown`] — the three names, copied out before the case started — is held
/// by the caller. So the panic unwinds the task, the caller still has the names, the drops run, and
/// the panic is then resumed with [`JoinError::into_panic`], which is what keeps libtest reporting
/// the failure at the line that failed, with the message the test wrote. A case that returns `Err`
/// is not resumed: it is the caller's `Err`, after the teardown ran.
///
/// The task is also why `F` and its future are `Send + 'static`: capture clones (an `Arc<Source>`,
/// an `Arc<Mutex<…>>` of what the case observed), not borrows of the test's stack.
pub async fn with_fixture<T, F, Fut>(source: &Source, tag: &str, body: F) -> Result<T>
where
    F: FnOnce(Fixture) -> Fut + Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let fx = Fixture::create(source, tag).await?;
    // Copied out BEFORE the case can fail, and owned by this function, not by the task.
    let cleanup = fx.teardown_handle();
    let ran = tokio::spawn(async move { body(fx).await }).await;
    let gone = cleanup.run().await;
    match ran {
        Ok(inner) => {
            gone?;
            inner
        }
        Err(e) if e.is_panic() => {
            if let Err(te) = gone {
                // The case's own failure is the one libtest should show, but a teardown that failed
                // means an object survived on a shared server, and that is never silent.
                eprintln!(
                    "[{}] the case panicked AND its teardown failed: {} / {} / {} may still exist \
                     on this server: {te:#}",
                    source.flavor, cleanup.schema, cleanup.publication, cleanup.slot
                );
            }
            std::panic::resume_unwind(e.into_panic())
        }
        Err(e) => Err(anyhow!(
            "the case's task could not be joined (cancelled, or its runtime shut down): {e}"
        )),
    }
}

// ---------------------------------------------------------------------------------------------
// scenario_pg: the parameterized suites, once per PostgreSQL entry
// ---------------------------------------------------------------------------------------------

/// Runs `f` against every PostgreSQL source [`servers_or_skip`] returns (side by side) and panics
/// with a summary if any of them failed — the shape [`super::scenario`] has for the MySQL family,
/// with the source list instead of `LAZYVIEW_TEST_DSNS` and a [`Source`] (descriptor included)
/// instead of a [`super::Ctx`]: a PostgreSQL-source suite has no engine of its own to hold, so
/// what it needs from the harness is the endpoint and what that endpoint can do.
///
/// Each entry that ran prints its descriptor, so the leg's log carries which capabilities were
/// on. A server that is not there is a SKIP (or, with `LAZYVIEW_TEST_REQUIRE_PG=1`, a failure),
/// never a silent pass.
pub fn scenario_pg<F, Fut>(test: &str, f: F)
where
    F: Fn(Arc<Source>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let real_test = super::real_test_name(test);
    let test_name = test.to_string();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("test runtime");
    rt.block_on(
        super::SCENARIO_TEST_NAME.scope(real_test.clone(), async move {
            let Some(sources) = servers_or_skip(&test_name).await else {
                return;
            };
            let f = Arc::new(f);
            let mut handles = Vec::new();
            for src in sources {
                let f = f.clone();
                let test_name = test_name.clone();
                let real_test = real_test.clone();
                let src = Arc::new(src);
                handles.push((
                    src.clone(),
                    tokio::spawn(super::SCENARIO_TEST_NAME.scope(real_test, async move {
                        let r = tokio::time::timeout(run_timeout(), f(src.clone())).await;
                        match r {
                            Ok(Ok(())) => Ok(()),
                            Ok(Err(e)) => Err(format!("[{}] FAILED: {e:#}", src.flavor)),
                            Err(_) => Err(format!(
                                "[{}] timed out after {:?}",
                                src.flavor,
                                run_timeout()
                            )),
                        }
                        .map_err(|msg| format!("{msg} (test {test_name})"))
                    })),
                ));
            }
            let mut failures = Vec::new();
            for (src, h) in handles {
                match h.await {
                    Ok(Ok(())) => {}
                    Ok(Err(msg)) => failures.push(msg),
                    Err(e) => failures.push(format!(
                        "[{}] scenario task panicked: {}",
                        src.flavor,
                        if e.is_cancelled() {
                            e.to_string()
                        } else {
                            panic_msg(e.into_panic())
                        }
                    )),
                }
            }
            if !failures.is_empty() {
                panic!(
                    "{test_name} failed on {} PostgreSQL source run(s):\n\n{}",
                    failures.len(),
                    failures.join("\n\n")
                );
            }
        }),
    );
    rt.shutdown_timeout(Duration::from_secs(5));
}

fn clip(s: &str) -> String {
    let c: String = s.chars().take(90).collect();
    if s.chars().count() > 90 {
        format!("{c}…")
    } else {
        c
    }
}
