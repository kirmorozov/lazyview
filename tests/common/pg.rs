//! PostgreSQL as a *target* (issue #56, PR C1): the harness side. Servers come from
//! `LAZYVIEW_TEST_PG_DSNS` (never `LAZYVIEW_TEST_DSNS`, which is the source list), each test
//! schema is a fresh `lvt_<tag>_<6 letters>` (the prefix CI's grants and leftover cleanup key
//! on), and `fetch` renders every cell into the bytes the MySQL oracle's `fetch` produces,
//! from the PostgreSQL column type (the T2 map's forms) — one small table, no per-view rules:
//! integers/numeric/text as-is; `real`/`double precision` as the `f64` bit pattern (both sides
//! parsed, never compared as text); `date`/`timestamp` as-is; `timestamp with time zone` with
//! its constant `+00` stripped (session `TimeZone='UTC'`); `text` TIME as-is (equal to
//! `datum.rs`'s canonical form); `bytea` hex-decoded (session `bytea_output='hex'`); `jsonb`
//! reparsed with `serde_json` and re-serialized with sorted keys (PG sorts and dedups keys,
//! `mv::json_canonical` does not). `_lv_*` columns are visible on a PostgreSQL target (D6), so
//! `fetch` selects only the columns that do not start with `_lv_` — what a reader sees.
//! Reuses `tokio_postgres` (a lib dependency since T1): no second driver.

use std::sync::{Mutex, OnceLock};

use anyhow::{Context, Result};
use tokio_postgres::Client;

use super::{dsn_with_db, oracle};

/// One PostgreSQL server from `LAZYVIEW_TEST_PG_DSNS` (a target, never a source).
#[derive(Debug, Clone)]
pub struct Server {
    /// Flavor label from `LAZYVIEW_TEST_PG_DSNS`, e.g. `pg17`.
    pub flavor: String,
    /// DSN as given; its database is the admin database, test schemas live next to it.
    pub base_dsn: String,
}

/// A test's own schema on one PostgreSQL target (its database and schema share the `lvt_`
/// name, so the engine's `schema_of` path yields exactly `schema`).
#[derive(Debug, Clone)]
pub struct PgDb {
    pub flavor: String,
    pub schema: String,
    /// DSN pointing at this database (= schema) of the target.
    pub dsn: String,
}

impl PgDb {
    /// A client on this schema: a fresh connection with `search_path` set to it. The driver
    /// task runs until the client drops, so no backend outlives the test.
    pub async fn client(&self) -> Result<Client> {
        let c = connect(&self.dsn).await?;
        c.batch_execute(&format!("SET search_path TO {}", qid(&self.schema)))
            .await
            .with_context(|| format!("SET search_path on {}/{}", self.schema, "pg"))?;
        Ok(c)
    }
}

/// One PostgreSQL column the comparison sees (visible columns only, `_lv_*` dropped).
#[derive(Debug, Clone)]
pub struct Col {
    pub name: String,
    /// `information_schema.columns.data_type`, e.g. `double precision`, `jsonb`.
    pub ty: String,
    pub not_null: bool,
}

/// Servers listed in `LAZYVIEW_TEST_PG_DSNS`, or `None` when unset/empty.
pub fn pg_servers() -> Option<Vec<Server>> {
    let raw = std::env::var("LAZYVIEW_TEST_PG_DSNS").ok()?;
    let mut out = Vec::new();
    for (i, part) in raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .enumerate()
    {
        let (flavor, dsn) = match part.split_once('=') {
            Some((n, d)) if !n.contains("://") => (n.trim().to_string(), d.trim().to_string()),
            _ => (format!("pg{i}"), part.to_string()),
        };
        out.push(Server {
            flavor,
            base_dsn: dsn,
        });
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

/// The servers for a PostgreSQL-target scenario: `Some` when published, `None` after printing
/// a SKIP line when not — unless `LAZYVIEW_TEST_REQUIRE_PG=1`, where a missing server fails.
pub fn servers_or_skip(test: &str) -> Option<Vec<Server>> {
    match pg_servers() {
        Some(s) => Some(s),
        None => {
            if std::env::var("LAZYVIEW_TEST_REQUIRE_PG").is_ok_and(|v| v.trim() == "1") {
                panic!(
                    "{test}: LAZYVIEW_TEST_REQUIRE_PG=1 but LAZYVIEW_TEST_PG_DSNS lists no server"
                );
            }
            super::skip_scenario(
                test,
                "no PostgreSQL target (LAZYVIEW_TEST_PG_DSNS unset; LAZYVIEW_TEST_REQUIRE_PG=1 fails instead)",
            );
            None
        }
    }
}

/// One line per PostgreSQL leg that ran for real, written past libtest's capture (like `SKIP`),
/// so a CI step counts from its own output the legs it executed instead of trusting a skip note.
/// The one writer of the `PG-LEG` line the grid counts (`integration-pg`, steps
/// `indexes (postgres target)` and `throughput (postgres target)`): `tests/indexes.rs` passes the
/// case id as `leg`, `tests/bench_throughput.rs` passes the shape name.
pub fn leg_ran(test: &str, leg: &str, server: &Server) {
    use std::io::Write as _;
    let _ = writeln!(
        std::io::stderr(),
        "PG-LEG {test} {leg}: ran on {}",
        server.flavor
    );
}

fn qid(id: &str) -> String {
    format!("\"{}\"", id.replace('"', "\"\""))
}

/// One attempt: connect and spawn the driver task (joined when the client drops).
///
/// TLS comes from the DSN, read by the product's own parser (`target::postgres::parse_target_dsn`)
/// with the product's own rustls config. That is not decoration: a managed PostgreSQL — Amazon RDS,
/// Aurora — runs `rds.force_ssl=1` (the parameter group the AWS matrix requires, and the local
/// servers' answer to it), where the server refuses a plaintext startup outright. A harness that
/// hardcoded `NoTls` could therefore never reach a managed target: the row would bill for a run that
/// had not connected. A DSN with no `sslmode` — every server CI starts locally — keeps the plaintext
/// path exactly as it was, so no existing leg changes.
pub async fn connect(dsn: &str) -> Result<Client> {
    let (parsed, policy, rootcert) = lazyview::target::postgres::parse_target_dsn(dsn)?;
    let cfg = parsed
        .parse::<tokio_postgres::Config>()
        .with_context(|| format!("parsing the PostgreSQL DSN {parsed}"))?;
    // Two arms, two driver streams (`NoTlsStream` and `RustlsStream`), so each side is its own
    // block: both spawn their driver task and hand back the same `Client`.
    connect_with(cfg, &parsed, policy, rootcert.as_deref()).await
}

/// A session on `dsn` that says who it is and, with `read_only`, one that the **server** — not the
/// caller — keeps every transaction of read-only.
///
/// Both settings travel in the startup packet, not in `SET` statements, for two reasons. A statement
/// at session start is a transaction like any other, and one that fails there leaves the leg holding
/// a half-built session it did not ask for; and `default_transaction_read_only` carried this way is
/// in force before the session's first statement and cannot be reset by anything that runs in
/// between, so a write the code under test ever grows is refused by the server rather than noticed
/// by the test file. `application_name` identifies the session in `pg_stat_activity` and in the
/// server's log, which is how a leg that dies on a server the whole suite shares is traced to its
/// own objects. `tests/pgsrc_ha.rs` checks both settings from the server side (`read_only_proof`)
/// before it trusts a verdict on the session.
pub async fn connect_named(dsn: &str, app: &str, read_only: bool) -> Result<Client> {
    let (parsed, policy, rootcert) = lazyview::target::postgres::parse_target_dsn(dsn)?;
    let mut cfg = parsed
        .parse::<tokio_postgres::Config>()
        .with_context(|| format!("parsing the PostgreSQL DSN {parsed}"))?;
    cfg.application_name(app);
    if read_only {
        cfg.options("-c default_transaction_read_only=on");
    }
    connect_with(cfg, &parsed, policy, rootcert.as_deref()).await
}

async fn connect_with(
    cfg: tokio_postgres::Config,
    dsn: &str,
    policy: lazyview::target::postgres::TlsPolicy,
    rootcert: Option<&str>,
) -> Result<Client> {
    match policy {
        lazyview::target::postgres::TlsPolicy::Prefer
        | lazyview::target::postgres::TlsPolicy::Disable => {
            let (client, conn) = cfg
                .connect(tokio_postgres::NoTls)
                .await
                .with_context(|| format!("connecting to PostgreSQL {dsn}"))?;
            spawn_driver(conn);
            Ok(client)
        }
        lazyview::target::postgres::TlsPolicy::Require => {
            let tls = tokio_postgres_rustls::MakeRustlsConnect::new(
                lazyview::target::postgres::client_config(rootcert)?,
            );
            let (client, conn) = cfg
                .connect(tls)
                .await
                .with_context(|| format!("connecting to PostgreSQL {dsn} over TLS"))?;
            spawn_driver(conn);
            Ok(client)
        }
    }
}

/// The driver task, which lives as long as the `Client` does: its send side closes when the client
/// drops, so no backend outlives the test that opened it.
fn spawn_driver<C>(conn: C)
where
    C: std::future::Future<Output = Result<(), tokio_postgres::Error>> + Send + 'static,
{
    tokio::spawn(async move {
        let _ = conn.await;
    });
}

fn registry() -> &'static Mutex<Vec<(String, String)>> {
    static R: OnceLock<Mutex<Vec<(String, String)>>> = OnceLock::new();
    R.get_or_init(Default::default)
}

/// A fresh schema on `server`: database and schema `lvt_<tag>_<6 letters>` (the engine's
/// `schema_of` path yields the schema), registered for [`drop_dbs`].
pub async fn new_pg_db(server: &Server, tag: &str) -> Result<PgDb> {
    let suffix: String = (0..6)
        .map(|_| {
            let n: u8 = rand::random();
            (b'a' + n % 26) as char
        })
        .collect();
    let name = format!("lvt_{tag}_{suffix}");
    let admin = connect(&server.base_dsn)
        .await
        .with_context(|| format!("[{}] PostgreSQL admin connection", server.flavor))?;
    admin
        .batch_execute(&format!("CREATE DATABASE {}", qid(&name)))
        .await
        .with_context(|| format!("CREATE DATABASE {name}"))?;
    drop(admin);
    let dsn = dsn_with_db(&server.base_dsn, &name);
    let client = connect(&dsn).await?;
    client
        .batch_execute(&format!("CREATE SCHEMA {}", qid(&name)))
        .await
        .with_context(|| format!("CREATE SCHEMA {name}"))?;
    drop(client);
    registry()
        .lock()
        .unwrap()
        .push((server.base_dsn.clone(), name.clone()));
    Ok(PgDb {
        flavor: server.flavor.clone(),
        schema: name,
        dsn,
    })
}

/// Drops this test's databases (`WITH (FORCE)`: the engine's backends go too). Only the
/// databases of `dbs`: concurrent scenario runs share the registry and must not drop each
/// other's schemas.
pub async fn drop_dbs(dbs: &[PgDb]) -> Result<()> {
    let mine: Vec<(String, String)> = {
        let mut reg = registry().lock().unwrap();
        let keep = |n: &String| !dbs.iter().any(|d| &d.schema == n);
        let out = reg.iter().filter(|(_, n)| !keep(n)).cloned().collect();
        reg.retain(|(_, n)| keep(n));
        out
    };
    let mut first = None;
    for (admin_dsn, name) in mine {
        let r = async {
            let client = connect(&admin_dsn).await?;
            client
                .batch_execute(&format!(
                    "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                    qid(&name)
                ))
                .await
                .with_context(|| format!("DROP DATABASE {name}"))?;
            drop(client);
            Ok(())
        }
        .await;
        if r.is_err() && first.is_none() {
            first = r.err();
        }
    }
    first.map_or(Ok(()), Err)
}

/// The visible columns of `"schema"."table"` in declaration order (the `_lv_*` columns are
/// visible on a PostgreSQL target (D6) but not what a reader of the view sees).
pub async fn columns(client: &Client, schema: &str, table: &str) -> Result<Vec<Col>> {
    let rows = client
        .query(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
            &[&schema.to_string(), &table.to_string()],
        )
        .await
        .with_context(|| format!("column types of {schema}.{table}"))?;
    Ok(rows
        .iter()
        .filter_map(|r| {
            let name: String = r.get(0);
            if name.starts_with("_lv_") {
                return None;
            }
            Some(Col {
                name,
                ty: r.get(1),
                not_null: r.get::<_, String>(2) == "NO",
            })
        })
        .collect())
}

/// Whether `"schema"."table"` exists.
pub async fn table_exists(client: &Client, schema: &str, table: &str) -> Result<bool> {
    let rows = client
        .query(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2",
            &[&schema.to_string(), &table.to_string()],
        )
        .await?;
    Ok(!rows.is_empty())
}

/// Whether `"schema"."table"` has a unique index — the row key its upserts name (T4's
/// `ON CONFLICT` target; the same fact `PgConn::has_row_index` checks on the engine side).
pub async fn has_row_index(client: &Client, schema: &str, table: &str) -> Result<bool> {
    let rows = client
        .query(
            "SELECT count(*) FROM pg_index i \
             JOIN pg_class t ON t.oid = i.indrelid \
             JOIN pg_namespace n ON n.oid = t.relnamespace \
             WHERE n.nspname = $1 AND t.relname = $2 AND i.indisunique",
            &[&schema.to_string(), &table.to_string()],
        )
        .await
        .with_context(|| format!("unique index of {schema}.{table}"))?;
    Ok(rows.first().is_some_and(|r| r.get::<_, i64>(0) > 0))
}

/// Reads `"schema"."table"` (visible columns only) as the oracle's `Table`, every cell rendered
/// into the bytes the MySQL oracle's `fetch` produces for the column's type (module docs).
pub async fn fetch(client: &Client, schema: &str, table: &str) -> Result<oracle::Table> {
    let cols = columns(client, schema, table).await?;
    client.batch_execute("SET extra_float_digits = 1").await?;
    client.batch_execute("SET bytea_output = 'hex'").await?;
    client.batch_execute("SET TimeZone = 'UTC'").await?;
    let list = cols
        .iter()
        .map(|c| format!("{}::text", qid(&c.name)))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {list} FROM {}.{}", qid(schema), qid(table));
    let rows = client
        .query(sql.as_str(), &[])
        .await
        .with_context(|| format!("fetching {schema}.{table} from PostgreSQL"))?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut cells = Vec::with_capacity(cols.len());
        for (i, c) in cols.iter().enumerate() {
            let txt: Option<String> = row.get(i);
            cells.push(match txt {
                None => None,
                Some(t) => Some(normalize_pg(&c.ty, &t)?),
            });
        }
        out.push(cells);
    }
    Ok(oracle::Table {
        columns: cols.iter().map(|c| c.name.clone()).collect(),
        rows: out,
    })
}

/// The PostgreSQL text of a cell (`extra_float_digits=1`, `bytea_output='hex'`, `TimeZone=UTC`)
/// rendered into the comparison bytes of its column type.
pub fn normalize_pg(ty: &str, text: &str) -> Result<Vec<u8>> {
    Ok(match ty {
        "real" | "double precision" => f64_bits(text)?,
        "timestamp with time zone" => {
            strip_frac_zeros(text.strip_suffix("+00").unwrap_or(text)).into_bytes()
        }
        "bytea" => hex_decode(text)?,
        "jsonb" => json_canonical(text)?.into_bytes(),
        t if t.starts_with("timestamp") => strip_frac_zeros(text).into_bytes(),
        _ => text.as_bytes().to_vec(),
    })
}

/// MySQL prints a `datetime(6)` with all six fraction digits (`...54.971160`), PostgreSQL
/// trims trailing ones (`...54.97116`) — the same value, so the fraction is compared with its
/// trailing zeros (and the dot) removed on both sides.
fn strip_frac_zeros(text: &str) -> String {
    match text.split_once('.') {
        Some((d, f)) => {
            let f = f.trim_end_matches('0');
            if f.is_empty() {
                d.to_string()
            } else {
                format!("{d}.{f}")
            }
        }
        None => text.to_string(),
    }
}

/// The MySQL oracle text of the same column rendered into the same comparison bytes (floats
/// and `jsonb` only; the other forms agree as bytes already).
pub fn normalize_src(ty: &str, cell: Option<Vec<u8>>) -> Result<Option<Vec<u8>>> {
    match (ty, cell) {
        ("real" | "double precision", Some(b)) => Ok(Some(f64_bits(&String::from_utf8_lossy(&b))?)),
        ("jsonb", Some(b)) => Ok(Some(
            json_canonical(&String::from_utf8_lossy(&b))?.into_bytes(),
        )),
        (t, Some(b)) if t.starts_with("timestamp") || t == "date" => Ok(Some(
            strip_frac_zeros(&String::from_utf8_lossy(&b)).into_bytes(),
        )),
        (_, c) => Ok(c),
    }
}

fn f64_bits(text: &str) -> Result<Vec<u8>> {
    let v: f64 = text
        .trim()
        .parse()
        .with_context(|| format!("not a float: {text:?}"))?;
    Ok(v.to_bits().to_le_bytes().to_vec())
}

fn hex_decode(text: &str) -> Result<Vec<u8>> {
    let hex = text.strip_prefix("\\x").unwrap_or(text);
    anyhow::ensure!(hex.len().is_multiple_of(2), "odd hex length in {text:?}");
    (0..hex.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&hex[i..i + 2], 16)
                .with_context(|| format!("bad hex byte in {text:?}"))
        })
        .collect()
}

/// Reparse with `serde_json` and re-serialize with sorted keys (PG's jsonb sorts and dedups
/// keys, `mv::json_canonical` does not, so both sides go through here).
fn json_canonical(text: &str) -> Result<String> {
    let v: serde_json::Value =
        serde_json::from_str(text).with_context(|| format!("not JSON: {}", clip(text)))?;
    Ok(json_of(&v))
}

fn json_of(v: &serde_json::Value) -> String {
    use serde_json::Value as J;
    match v {
        J::Null => "null".to_string(),
        J::Bool(b) => b.to_string(),
        J::Number(n) => n.to_string(),
        J::String(s) => serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\"")),
        J::Array(a) => format!("[{}]", a.iter().map(json_of).collect::<Vec<_>>().join(",")),
        J::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            format!(
                "{{{}}}",
                keys.iter()
                    .map(|k| format!(
                        "{}:{}",
                        serde_json::to_string(k).unwrap_or_else(|_| format!("\"{k}\"")),
                        m.get(k.as_str())
                            .map(json_of)
                            .unwrap_or_else(|| "null".to_string())
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }
    }
}

fn clip(s: &str) -> String {
    let c = s.chars().take(60).collect::<String>();
    if s.chars().count() > 60 {
        format!("{c}…")
    } else {
        c
    }
}

fn is_zero_date(b: &[u8]) -> bool {
    b.starts_with(b"0000-00-00")
}

fn is_date_family(ty: &str) -> bool {
    ty == "date" || ty.starts_with("timestamp")
}

/// Lines both tables up for [`oracle::diff_tables`]: the source side through
/// [`normalize_src`], and the zero-date rule (D5) — in a NOT NULL date column a source zero
/// date compares as NULL on both sides (the writer sends NULL there); a *nullable* date column
/// that holds one is dropped from both tables and the row count is asserted instead (the test
/// comments on this).
pub fn align(
    cols: &[Col],
    expected: oracle::Table,
    actual: oracle::Table,
) -> (oracle::Table, oracle::Table, Option<String>) {
    let n = cols.len();
    let zero_in = |i: usize, rows: &[Vec<Option<Vec<u8>>>]| {
        rows.iter().any(|r| {
            r.get(i)
                .is_some_and(|c| c.as_deref().is_some_and(is_zero_date))
        })
    };
    let mut keep = vec![true; n];
    let mut note = None;
    for (i, c) in cols.iter().enumerate() {
        if is_date_family(&c.ty) && !c.not_null && zero_in(i, &expected.rows) {
            keep[i] = false;
            note = Some(format!(
                "  column `{}` is a nullable date column holding a source zero date: skipped, \
                 the row count is asserted instead (oracle {} rows, MV {} rows)\n",
                c.name,
                expected.rows.len(),
                actual.rows.len()
            ));
        }
    }
    if keep.iter().any(|k| !k) && expected.rows.len() != actual.rows.len() {
        return (
            expected.clone(),
            actual.clone(),
            Some(note.clone().unwrap_or_else(|| {
                format!(
                    "  row count with a skipped zero-date column: oracle {} vs MV {}\n",
                    expected.rows.len(),
                    actual.rows.len()
                )
            })),
        );
    }
    let map = |rows: &[Vec<Option<Vec<u8>>>]| -> Vec<Vec<Option<Vec<u8>>>> {
        rows.iter()
            .map(|r| {
                (0..n)
                    .filter(|i| keep[*i])
                    .map(|i| {
                        let cell = r.get(i).cloned().flatten();
                        if is_date_family(&cols[i].ty)
                            && cols[i].not_null
                            && cell.as_deref().is_some_and(is_zero_date)
                        {
                            return None;
                        }
                        let fallback = cell.clone();
                        normalize_src(&cols[i].ty, cell).unwrap_or(fallback)
                    })
                    .collect()
            })
            .collect()
    };
    (
        oracle::Table {
            columns: (0..n)
                .filter(|i| keep[*i])
                .map(|i| cols[i].name.clone())
                .collect(),
            rows: map(&expected.rows),
        },
        oracle::Table {
            columns: (0..n)
                .filter(|i| keep[*i])
                .map(|i| cols[i].name.clone())
                .collect(),
            rows: map(&actual.rows),
        },
        None,
    )
}

// ── The shared observables of an index/lock case on a PostgreSQL target ─────────────────────
// (2026-12-14, lv-worker-pgt-ra, #278 pg-parity row 2): the engine-as-process cases that park or
// interrupt the engine's OWN index DDL read these, one copy for the whole suite as the mechanical
// guard asks of harness helpers. R-B's lock_timeout case (`tests/indexes.rs`, lv-worker-pgt-rb)
// uses these same names and signatures, so the two PRs cannot drift apart.

/// The engine's own index DDL for `table`, as the target's process list shows it: one row per
/// session running a `CREATE INDEX CONCURRENTLY` against this table right now, with how long that
/// ONE statement has been running and what its backend is waiting for. The PostgreSQL twin of the
/// MySQL cases' `information_schema.PROCESSLIST` poll (`DECL_DDL_LIKE`), and the witness for any
/// case that interrupts a build: that the statement the engine sent is really sitting on the server
/// (so a `kill -9` interrupts a build in flight and not a finished one), and which backend a crash
/// orphaned (`pg_terminate_backend` needs its pid). A statement that inherits the session's general
/// `lock_timeout` (the config's `lock_wait_s`, 60 s by default — `target::postgres::session_setup`)
/// ages to that ceiling; the case reads the age so a failure message can say what it watched.
///
/// Only the `CREATE` is matched by the table name: `DROP INDEX CONCURRENTLY`
/// (`target::postgres::converge_declarations`) names the INDEX, not its table, so a parked drop is
/// not attributable to a table from the statement text alone — and the pass that drops always owes
/// the `CREATE` of the same name right after it, which is the statement that carries the wait.
pub async fn pg_ddl_in_flight(
    client: &Client,
    schema: &str,
    table: &str,
) -> Result<Vec<(i32, String, f64, String, String)>> {
    let rows = client
        .query(
            "SELECT pid, to_char(query_start, 'YYYY-MM-DD\"T\"HH24:MI:SS.MS')::text, \
                    EXTRACT(EPOCH FROM (now() - query_start))::float8, \
                    coalesce(wait_event_type, '-'), coalesce(wait_event, '-') \
             FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'active' \
               AND query ~* '^[[:space:]]*CREATE[[:space:]]+INDEX[[:space:]]+CONCURRENTLY' \
               AND query LIKE $1 \
             ORDER BY pid",
            &[&format!("%\"{schema}\".\"{table}\"%")],
        )
        .await
        .with_context(|| {
            format!("the in-flight index DDL of {schema}.{table} (pg_stat_activity)")
        })?;
    Ok(rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)))
        .collect())
}

/// `(oid, relfilenode)` of the index `name` of `schema`.`table`, or `None` when the table does not
/// carry it. Reading the PAIR and not the name is what pins "the sweep built it ONCE": a pass that
/// drops and re-creates the index on every period leaves the same name on the table while the
/// physical build underneath it changes, which is the loop-shaped failure such a case rules out.
/// A catalog read, and for the same reason every other catalog read here is one: never
/// `pg_indexes`, whose `pg_get_indexdef(oid)` opens each index outside the snapshot.
pub async fn pg_index_ident(
    client: &Client,
    schema: &str,
    table: &str,
    name: &str,
) -> Result<Option<(i64, i64)>> {
    let row = client
        .query_opt(
            "SELECT c.oid::int8, c.relfilenode::int8 \
             FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid \
             JOIN pg_class t ON t.oid = i.indrelid \
             JOIN pg_namespace n ON n.oid = t.relnamespace \
             WHERE n.nspname = $1 AND t.relname = $2 AND c.relname = $3",
            &[&schema.to_string(), &table.to_string(), &name.to_string()],
        )
        .await
        .with_context(|| format!("the physical identity of index `{name}` of {schema}.{table}"))?;
    Ok(row.map(|r| (r.get(0), r.get(1))))
}

/// The parked idle transaction a case gates a concurrent index build on. It writes its OWN scratch
/// table rather than a row of the view table on purpose: an idle `UPDATE` of a view row would put the
/// engine's own flush behind a row lock, which is a stall no such case means to measure (and
/// an `ACCESS EXCLUSIVE` gate would block the writes a lock case has to keep flowing). What the
/// concurrent build waits for is the parked session's snapshot and its assigned XID
/// (`CREATE INDEX CONCURRENTLY`'s "waiting for writers" phase), and an idle-in-transaction writer
/// holds both — measured on pg17: the build parks there indefinitely, bounded only by the session's
/// `lock_timeout`.
///
/// No `pg_sleep` and no timer: the session simply stays `idle in transaction` until the caller rolls
/// it back.
pub async fn pg_park_gate(client: &Client) -> Result<()> {
    client
        .batch_execute("CREATE TABLE IF NOT EXISTS gate_lock (id int PRIMARY KEY, v int)")
        .await
        .context("pg gate: the scratch table")?;
    client
        .batch_execute("BEGIN")
        .await
        .context("pg gate: BEGIN")?;
    client
        .batch_execute("INSERT INTO gate_lock VALUES (1, 1)")
        .await
        .context("pg gate: the parked write")?;
    Ok(())
}

/// Releases the gate (the parked row is the test's own, so nothing else has to wait for it).
pub async fn pg_release_gate(client: &Client) -> Result<()> {
    client
        .batch_execute("ROLLBACK")
        .await
        .context("pg gate: ROLLBACK")?;
    client
        .batch_execute("DROP TABLE IF EXISTS gate_lock")
        .await
        .context("pg gate: cleanup")?;
    Ok(())
}

/// One count on the target's own table — the PostgreSQL twin of the MySQL cases' `scalar_i64`
/// probe, and the way a PG leg asks "did the write I took on the source reach the view?".
pub async fn pg_count(client: &Client, sql: &str) -> Result<i64> {
    let v: i64 = client
        .query_one(sql, &[])
        .await
        .with_context(|| format!("the target probe: {sql}"))?
        .get(0);
    Ok(v)
}
