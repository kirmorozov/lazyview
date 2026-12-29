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

use anyhow::{bail, Context, Result};
use tokio_postgres::Client;

use super::{dsn_with_db, oracle, wait_until};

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

/// The PostgreSQL target of a leg, or `None` after a note (never a `SKIP` line). A missing target
/// is a failure when `LAZYVIEW_TEST_REQUIRE_PG=1`; otherwise `step` names the CI step that runs
/// the leg for real.
pub fn pg_target_or_note(ctx: &super::Ctx, leg: &str, step: &str) -> Option<Server> {
    match pg_servers().and_then(|v| v.into_iter().next()) {
        Some(server) => Some(server),
        None => {
            if std::env::var("LAZYVIEW_TEST_REQUIRE_PG").is_ok_and(|v| v.trim() == "1") {
                panic!(
                    "{} {leg}: LAZYVIEW_TEST_REQUIRE_PG=1 but LAZYVIEW_TEST_PG_DSNS lists no server",
                    ctx.test
                );
            }
            ctx.log(format!(
                "{leg}: PostgreSQL leg skipped (LAZYVIEW_TEST_PG_DSNS unset; CI runs it in the \
                 integration-pg job, step `{step}`)"
            ));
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

/// Says on the run's note line which PostgreSQL server a case spoke to. `Ctx::label` — the `[case on
/// <flavor>]` prefix every failure line carries — names the servers the SCENARIO bound, which for a
/// MySQL-source view with a PostgreSQL target is the MySQL one alone; the target arrives from
/// [`pg_servers`]'s separate variable and never joins that label. A pair run (`mysql84+pg17` in
/// `tmp/lvs-suite.sh`) therefore failed as `[case on mysql84]` and read like a MySQL-only case,
/// which is how a case that had in fact been talking to PostgreSQL for its whole life was concluded
/// never to have met it (lv-super, on proof5: "a label is a claim, a log line is an observation").
/// [`leg_ran`] is the witness that a PostgreSQL leg EXECUTED, for the grid to count; this is the same
/// fact placed where a red can be read.
pub fn note_target(ctx: &super::Ctx, server: &Server) {
    ctx.note(format!("PostgreSQL target: {}", server.flavor));
}

/// A PostgreSQL identifier, quoted: the one spelling every harness module that sends a name the
/// test invented uses (the source side re-exports it, `tests/common/pgsrc.rs`).
pub fn qid(id: &str) -> String {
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

/// One row of the server's process list describing an index build the engine has in flight:
/// `pid`, `query_start`, the seconds that ONE statement has been running, `wait_event_type` and
/// `wait_event` (both `-` when the backend is not waiting at all). Named because three helpers
/// speak it, and because a five-tuple written out twice is how a field order stops being obvious.
pub type PgDdlRow = (i32, String, f64, String, String);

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
pub async fn pg_ddl_in_flight(client: &Client, schema: &str, table: &str) -> Result<Vec<PgDdlRow>> {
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

/// The parked idle transaction a case gates a concurrent index build on: an open transaction that
/// **writes the table the build is building**, in a form that locks NO row. The caller must confirm
/// the park with [`pg_wait_build_parked`] before believing it.
///
/// What parks a `CREATE INDEX CONCURRENTLY` is a lock on *that table* strong enough that the build's
/// own first phase waits it out. The server names that phase — `pg_stat_progress_create_index.phase`
/// reads `waiting for writers before build`, with `lockers_total = 1`, `lockers_done = 0` and
/// `current_locker_pid` = the gate's backend — measured on pg17, and pg18 and pg19 print the same
/// row from this case's own green log. The process list shows the same backend as `Lock/virtualxid`.
/// It waits out the transactions holding a lock on the table that CONFLICTS WITH `SHARE`, which is
/// exactly what separates the six shapes measured for this helper, each build carrying its own session
/// `lock_timeout`, so a parked one ends as a `55P03` cancellation with the INVALID index left, which
/// is how each row tells "parked" from "finished":
///
/// * an idle-in-transaction session that wrote only some OTHER (scratch) table — the shape this
///   helper had until the measurement — does **not** park it (0.47 s, no wait event ever sampled;
///   pgt-rb measured the same shape at 0.04 s `IO/WalSync`, and an earlier run of this file's own
///   case killed a build that had waited 0.0 s on `IO/WalSync`, i.e. the table scan, not a wait). It
///   holds nothing on the built table, so it is not one of its lockers.
/// * `SELECT ... FOR NO KEY UPDATE` (0.44 s) and `LOCK TABLE ... IN ROW SHARE` (0.50 s) do **not**
///   park it either: `ROW SHARE` does not conflict with `SHARE`, so a `ROW SHARE` holder is not a
///   locker that phase waits for.
/// * A WRITE on the built table parks it, because `INSERT`/`UPDATE`/`DELETE` take `ROW EXCLUSIVE`,
///   which does conflict: `UPDATE ... SET col = col` on one existing row, `INSERT` of a new row, and
///   the shape used here all reached `Lock/virtualxid` and stayed there until the statement's
///   `lock_timeout` cancelled it, leaving the INVALID index behind.
///
/// The write deliberately matches ZERO rows (`WHERE 1 = 0`, and the server's own lock list says one
/// `ROW EXCLUSIVE` relation lock and `0` tuple locks), which is what keeps this gate honest for the
/// cases that use it: they all have to keep the engine's own flush flowing while the build is parked,
/// and a gate holding a row lock could stall a write on that row. Measured with this shape: a new
/// row landed in 0.16 s and an `UPDATE` of an existing row in 0.18 s while the build sat in that
/// phase. A parked `DROP INDEX CONCURRENTLY` (what a restarted engine's pass sends first) waits too
/// — `Lock/relation` — so a service that comes up behind it is coming up behind a real DDL wait, not
/// behind a wait that was never there.
///
/// No `pg_sleep` and no timer: the session simply stays `idle in transaction` until the caller rolls
/// it back. The column is whatever the table's first user column is — the assignment writes it back
/// to itself, so the statement could not change a value even if its `WHERE` matched.
pub async fn pg_park_gate(client: &Client, schema: &str, table: &str) -> Result<()> {
    let col: String = client
        .query_opt(
            "SELECT attname FROM pg_attribute \
             WHERE attrelid = ($1 || '.' || $2)::regclass AND attnum > 0 AND NOT attisdropped \
             ORDER BY attnum LIMIT 1",
            &[&schema.to_string(), &table.to_string()],
        )
        .await
        .with_context(|| format!("pg gate: a column of {schema}.{table} to write"))?
        .with_context(|| format!("pg gate: {schema}.{table} has no column to write"))?
        .get(0);
    client
        .batch_execute("BEGIN")
        .await
        .context("pg gate: BEGIN")?;
    client
        .batch_execute(&format!(
            "UPDATE \"{schema}\".\"{table}\" SET \"{col}\" = \"{col}\" WHERE 1 = 0"
        ))
        .await
        .with_context(|| format!("pg gate: the parked write on {schema}.{table}"))?;
    Ok(())
}

/// Whether a process-list row of a build (`pg_ddl_in_flight`'s shape) says the build is **waiting**
/// rather than working: `CREATE INDEX CONCURRENTLY`'s wait-for-WRITERS phases park on the server's
/// `Lock` wait event, on the virtual (or real) transaction id of the locker it is waiting out —
/// `pg_stat_progress_create_index` calls the first of them `waiting for writers before build` and
/// names the locker in `current_locker_pid` ([`pg_build_phase`]). Anything else — `IO/WalSync` in
/// particular — is the build doing its own work (the table scan), which is not a park and not what a
/// gated case means to interrupt.
pub fn pg_build_is_waiting(wait_event_type: &str, wait_event: &str) -> bool {
    wait_event_type == "Lock"
        || wait_event.contains("virtualxid")
        || wait_event.contains("transactionid")
}

/// Every index DDL the engine has in flight on `schema`.`table` — the `CREATE`s **and** the
/// `DROP INDEX CONCURRENTLY`s — as [`PgDdlRow`]s, for a case that must know whether a pass is alive.
///
/// [`pg_ddl_in_flight`] matches the `CREATE` by table name and nothing else, because `DROP INDEX
/// CONCURRENTLY` names the INDEX and not its table: a parked drop is not attributable to a table
/// from its statement text alone. That is right for asking "is a build in flight?" and wrong for
/// asking "is the pass doing anything?", because the pass that owes an INVALID index spends its time
/// cycling on exactly that DROP. pgt-rb measured the difference on pg17 (msg_542dde6a7775): with a
/// gate held and a 4 s `lock_timeout`, the `CREATE` parked and was cancelled, the pass then correctly
/// owed the orphan's drop-and-recreate, and the DROP parked behind the same gate — so a
/// `CREATE`-only witness showed ONE statement in 90 s and a healthy pass read as a dead one.
///
/// So this one matches either statement, attributed by the table (`"%schema"."table"%`, which a
/// `CREATE` carries and a qualified `DROP` may) or by any of `names`, the physical index names the
/// table is expected to be named in DDL for (`DROP INDEX CONCURRENTLY "schema"."i_total"`). Pass the
/// names you can predict; the table match stands on its own, so an empty `names` is the `CREATE`s
/// plus any `DROP` that happens to be qualified.
pub async fn pg_index_ddl_any(
    client: &Client,
    schema: &str,
    table: &str,
    names: &[String],
) -> Result<Vec<PgDdlRow>> {
    // One regex for both statements, and one LIKE-list built from the names: OR of patterns, so a
    // pass in either statement answers in one round trip (a case polling this from a wait_until
    // cannot afford two queries per poll and a gap between them).
    let mut params: Vec<String> = vec![format!("%\"{schema}\".\"{table}\"%")];
    let mut ors: Vec<String> = Vec::new();
    for (i, n) in names.iter().enumerate() {
        params.push(format!("%\"{n}\"%"));
        ors.push(format!("query LIKE ${}", i + 2));
    }
    let by_name = if ors.is_empty() {
        String::new()
    } else {
        format!(" OR {}", ors.join(" OR "))
    };
    let rows = client
        .query(
            &format!(
                "SELECT pid, to_char(query_start, 'YYYY-MM-DD\"T\"HH24:MI:SS.MS')::text, \
                        EXTRACT(EPOCH FROM (now() - query_start))::float8, \
                        coalesce(wait_event_type, '-'), coalesce(wait_event, '-') \
                 FROM pg_stat_activity \
                 WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'active' \
                   AND query ~* '^[[:space:]]*(CREATE|DROP)[[:space:]]+INDEX[[:space:]]+CONCURRENTLY' \
                   AND (query LIKE $1{by_name}) \
                 ORDER BY pid"
            ),
            &params
                .iter()
                .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
                .collect::<Vec<_>>(),
        )
        .await
        .with_context(|| format!("the engine's index DDL (either kind) on {schema}.{table}"))?;
    Ok(rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)))
        .collect())
}

/// The phase the server itself says the engine's build on `schema`.`table` is in, as
/// `pg_stat_progress_create_index.phase` names it, or `None` when no build of that table is in
/// progress. The join to the process list is what attributes a progress row to a TABLE: the progress
/// view has no table name of its own, only a pid, and the statement text is where the schema and
/// table appear.
///
/// This is the server's own word for what the case is interrupting, so a gated case quotes it instead
/// of paraphrasing a wait event: `waiting for writers before build` is the phase a table write holds
/// a build in, and `building index: loading tuples in tree` is the build working (the difference
/// between "the crash interrupted a wait" and "the crash interrupted a scan", which is the whole
/// premise of such a case).
pub async fn pg_build_phase(client: &Client, schema: &str, table: &str) -> Result<Option<String>> {
    let row = client
        .query_opt(
            "SELECT string_agg(p.phase, ' / ' ORDER BY p.pid) \
             FROM pg_stat_progress_create_index p JOIN pg_stat_activity a ON a.pid = p.pid \
             WHERE a.datname = current_database() AND a.pid <> pg_backend_pid() \
               AND a.query ~* '^[[:space:]]*CREATE[[:space:]]+INDEX[[:space:]]+CONCURRENTLY' \
               AND a.query LIKE $1",
            &[&format!("%\"{schema}\".\"{table}\"%")],
        )
        .await
        .with_context(|| {
            format!("the build phase of {schema}.{table} (pg_stat_progress_create_index)")
        })?;
    Ok(row.and_then(|r| r.get(0)))
}

/// Waits until the engine's build on `schema`.`table` is provably PARKED behind [`pg_park_gate`],
/// and returns that process-list row (`pid`, `query_start`, seconds running, wait type, wait event)
/// so the caller can name the backend it is about to orphan and how long the wait had already been.
///
/// This is the half of a gated case that makes the gate mean something, and it believes a park on TWO
/// server-side facts rather than on one caller's hope: the process list must report a `Lock` wait
/// ([`pg_build_is_waiting`]) AND the progress view must say the build is in a wait-for-writers phase
/// ([`pg_build_phase`]). A build that merely APPEARS on the process list proves only that a statement
/// arrived, and on a small table it is on that list for milliseconds, so a case that kills (or
/// measures) at that moment interrupts the table scan while believing it interrupted a lock wait —
/// which is exactly the wrong thing to have measured, and the thing an earlier run of this file's own
/// case did. Nothing believes "parked" without both.
pub async fn pg_wait_build_parked(
    client: &Client,
    schema: &str,
    table: &str,
    timeout: std::time::Duration,
) -> Result<PgDdlRow> {
    // A Mutex, not a RefCell: the poll's future has to stay `Send` (the harness runs cases on a
    // multi-threaded runtime), and this is the harness's own idiom for state a test thread updates
    // (`Ctx::note`). The guard never crosses an `await` — it is taken, written and dropped in one
    // statement after each query has returned.
    let seen: std::sync::Mutex<(Vec<PgDdlRow>, Option<String>)> =
        std::sync::Mutex::new((Vec::new(), None));
    let parked = wait_until(
        "the engine's CREATE INDEX CONCURRENTLY to be WAITING behind the gate",
        timeout,
        || async {
            let rows = pg_ddl_in_flight(client, schema, table).await?;
            let phase = pg_build_phase(client, schema, table).await?;
            let waiting = rows
                .iter()
                .any(|(_, _, _, ty, ev)| pg_build_is_waiting(ty, ev));
            // Both, from the same poll: a `Lock` wait event while the progress view still says the
            // build is scanning would be a transient lock wait, not the park this waits for.
            let parked = waiting
                && phase
                    .as_deref()
                    .is_some_and(|p| p.contains("waiting for writers"));
            *seen.lock().unwrap() = (rows, phase);
            Ok(parked)
        },
    )
    .await;
    let (rows, phase) = seen
        .into_inner()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match parked {
        Ok(()) => rows
            .into_iter()
            .find(|(_, _, _, ty, ev)| pg_build_is_waiting(ty, ev))
            .context("the parked build left the process list between polls"),
        Err(e) => bail!(
            "the build of {schema}.{table} was never parked (the gate held nothing, or the pass \
             never ran): last process-list rows {rows:?} (want wait_event_type Lock, e.g. \
             Lock/virtualxid) and last server phase {phase:?} (want a \"waiting for writers\" \
             phase): {e}"
        ),
    }
}

/// Releases the gate (it locked no row, so nothing has been waiting on it but index DDL).
pub async fn pg_release_gate(client: &Client) -> Result<()> {
    client
        .batch_execute("ROLLBACK")
        .await
        .context("pg gate: ROLLBACK")?;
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
