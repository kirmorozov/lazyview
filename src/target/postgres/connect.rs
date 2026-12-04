//! The PostgreSQL connection (PR T1): the driver task, the rustls connector and the session.
//! rustls with the `ring` provider built explicitly — the crate's `with_webpki_roots()` would
//! use the process-default provider, which belongs to `mysql_async`; building it here keeps
//! one crypto provider (the one in Cargo.lock) and no OpenSSL (D11).

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::{session_setup, PgConn};

impl PgConn {
    /// Connects and applies the session settings of [`session_setup`] on the new connection.
    pub(crate) async fn connect(
        dsn: &str,
        lock_wait_s: u64,
        connect_timeout: Duration,
    ) -> Result<PgConn> {
        // `sslrootcert` is a libpq parameter tokio-postgres does not parse: it is read here
        // (config.rs maps `<NAME>_TLS_CA` onto it, D11) and stripped before parsing. The builder
        // is shared with the walsender source (src/tls.rs): one definition of the target's rules.
        let (dsn, rootcert) = crate::tls::split_sslrootcert(dsn);
        let tls = MakeRustlsConnect::new(crate::tls::client_config(rootcert.as_deref())?);
        let (client, connection) =
            tokio::time::timeout(connect_timeout, tokio_postgres::connect(&dsn, tls))
                .await
                .map_err(|_| {
                    anyhow!(
                        "connecting to the PostgreSQL target: timed out after {connect_timeout:?}"
                    )
                })?
                .context("connecting to the PostgreSQL target")?;
        // The driver task ends when the Client is dropped (its send side closes).
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let pid: i32 = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .context("reading pg_backend_pid()")?
            .get(0);
        for stmt in session_setup(lock_wait_s) {
            client
                .execute(&stmt, &[])
                .await
                .with_context(|| format!("applying the session setting `{stmt}`"))?;
        }
        Ok(PgConn {
            client,
            pid,
            dsn: dsn.into_owned(),
        })
    }
}

// The rustls `ClientConfig` builder and the `sslrootcert` DSN rules moved to `src/tls.rs`
// (S2a-tls): the walsender source builds its session from the same code, so the target's rules
// have one definition. Behavior here is unchanged, byte for byte.
