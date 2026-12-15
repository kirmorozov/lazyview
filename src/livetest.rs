//! The live-server harness for the SQL audit's in-crate legs (the `live` test modules of
//! [`crate::target::postgres`] and [`crate::pgsrc::catalog`]). Test-only — `cfg(test)` in
//! `src/lib.rs`, never compiled into the library or the binary.
//!
//! It mirrors the integration harness `tests/common/pg.rs` (the same `LAZYVIEW_TEST_PG_DSNS`
//! list, the same `LAZYVIEW_TEST_REQUIRE_PG=1` strict switch, the same per-test schema) because
//! a `tests/*.rs` file cannot reach these legs: the statements they prove are private to their
//! modules, exactly like the TLS legs of [`crate::target::postgres::connect`] — the in-crate
//! precedent this harness's skip/strict shapes copy.
//!
//! Every row read here goes through `try_get` into an owned `Option<String>` (the no-panic rule
//! every live test in the repo follows: a wrong column type is an error line, never a panic).

use anyhow::{Context, Result};

/// One PostgreSQL server from `LAZYVIEW_TEST_PG_DSNS` (`flavor=postgres://...` entries, as
/// `tests/common/pg.rs` parses them).
pub(crate) struct Server {
    pub(crate) flavor: String,
    pub(crate) dsn: String,
}

/// The servers listed in `LAZYVIEW_TEST_PG_DSNS`, or `None` after printing a SKIP line when
/// unset — unless `LAZYVIEW_TEST_REQUIRE_PG=1`, where a missing server panics (the strict
/// switch `tests/common/pg.rs::servers_or_skip` uses, so a CI step that lost its env block
/// reads red instead of skipping green).
pub(crate) fn servers(test: &str) -> Option<Vec<Server>> {
    let raw = std::env::var("LAZYVIEW_TEST_PG_DSNS").ok();
    let mut out = Vec::new();
    for (i, part) in raw
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .enumerate()
    {
        let (flavor, dsn) = match part.split_once('=') {
            Some((n, d)) if !n.contains("://") => (n.trim().to_string(), d.trim().to_string()),
            _ => (format!("pg{i}"), part.to_string()),
        };
        out.push(Server { flavor, dsn });
    }
    if out.is_empty() {
        if std::env::var("LAZYVIEW_TEST_REQUIRE_PG").is_ok_and(|v| v.trim() == "1") {
            panic!("{test}: LAZYVIEW_TEST_REQUIRE_PG=1 but LAZYVIEW_TEST_PG_DSNS lists no server");
        }
        println!("SKIP {test}: no PostgreSQL server (LAZYVIEW_TEST_PG_DSNS unset)");
        return None;
    }
    Some(out)
}

/// One fresh schema of one server, owned by one test: every object a live test creates lives
/// here and leaves with [`Db::cleanup`], so nothing outlives the leg on a shared server.
pub(crate) struct Db {
    pub(crate) client: tokio_postgres::Client,
    driver: tokio::task::JoinHandle<()>,
    pub(crate) schema: String,
    cleaned: bool,
}

impl Db {
    /// Connects to `server` and creates schema `lvaudit_<tag>_<n>` (lower-case, server-unique
    /// through a process counter): the per-run servers of CI and of `tmp/lvs-suite.sh` die with
    /// the run, so an early return that skips the cleanup leaks at most one empty schema into a
    /// database that is about to be destroyed.
    pub(crate) async fn new(server: &Server, tag: &str) -> Result<Db> {
        let (client, conn) = tokio_postgres::connect(&server.dsn, tokio_postgres::NoTls)
            .await
            .with_context(|| format!("connecting to {}", crate::config::safe_dsn(&server.dsn)))?;
        let driver = tokio::spawn(async move {
            let _ = conn.await;
        });
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let schema = format!("lvaudit_{tag}_{}_{n}", std::process::id());
        client
            .batch_execute(&format!("CREATE SCHEMA {schema}"))
            .await
            .with_context(|| format!("creating schema {schema}"))?;
        Ok(Db {
            client,
            driver,
            schema,
            cleaned: false,
        })
    }

    /// Runs the statements in order (setup: the DDL the leg probes).
    pub(crate) async fn exec<S: AsRef<str>>(&self, stmts: &[S]) -> Result<()> {
        for s in stmts {
            self.client
                .batch_execute(s.as_ref())
                .await
                .with_context(|| format!("setup statement `{}`", s.as_ref()))?;
        }
        Ok(())
    }

    /// Fetches `sql` as text columns (`col::text` at the call site): `try_get` into owned
    /// `Option<String>`, so a wrong shape is an error line, never a panic.
    pub(crate) async fn rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let rows = self
            .client
            .query(sql, &[])
            .await
            .with_context(|| format!("query `{sql}`"))?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            let mut v = Vec::with_capacity(r.len());
            for i in 0..r.len() {
                v.push(
                    r.try_get::<_, Option<String>>(i)
                        .with_context(|| format!("column {i} of `{sql}` as text"))?,
                );
            }
            out.push(v);
        }
        Ok(out)
    }

    /// Drops the schema and its whole content, then closes the backend. Tests call it BEFORE
    /// asserting (the pgsrc convention: a red must not leave objects behind on a shared server).
    pub(crate) async fn cleanup(mut self) {
        self.drop_schema().await;
    }

    async fn drop_schema(&mut self) {
        if self.cleaned {
            return;
        }
        self.cleaned = true;
        // `IF EXISTS ... CASCADE`: the leg may have failed before (or after) creating anything.
        let _ = self
            .client
            .batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.schema))
            .await;
        self.driver.abort();
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        // The belt for an early `?` return: the backend must not outlive the test (the driver
        // task is aborted with it). The schema itself dies with the per-run server; a test that
        // runs to its end calls [`Db::cleanup`], which drops it for real.
        self.driver.abort();
    }
}
