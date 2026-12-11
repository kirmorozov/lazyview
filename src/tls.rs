//! The rustls client configuration both PostgreSQL halves build their TLS session from (D11).
//!
//! One file, one builder, two callers: the target (`src/target/postgres/connect.rs`) and the
//! walsender source (`src/pgsrc/walsender.rs`). They must speak the same TLS rules — the source's
//! row is explicit that it uses "the same sslmode/root-cert rules the PG TARGET already uses" —
//! and two copies of the rules drift. Both take `sslmode` and `sslrootcert` out of the DSN the same
//! way ([`split_tls_params`]); what each makes of the mode differs (the target maps `sslmode` onto a
//! `TlsPolicy` in `parse_target_dsn`, the source has its own mode table), so that stays with the
//! caller; what both put INTO rustls is here, and the `%XX` decoding both use is
//! [`crate::secrets::percent_decode`], the inverse of `src/config.rs`'s `encode`. The builder names
//! the `ring` provider explicitly rather than taking the process default:
//! `rustls::ClientConfig::builder()` would use whatever
//! `CryptoProvider` the process settled on, which belongs to `mysql_async`, and a second provider
//! in the tree is what broke MySQL-family TLS in CI run 46887816894 (the full story is the
//! `pgwire-replication` comment in [`Cargo.toml`](../../Cargo.toml)). `cargo tree` carries no
//! `aws-lc-rs`; nothing here may add one.

use std::sync::Arc;

use anyhow::{bail, Context, Result};

/// Pulls `sslmode=` and `sslrootcert=` out of a PostgreSQL DSN — the one split both halves make
/// before the DSN reaches `tokio-postgres`, which parses neither `sslrootcert` nor 0.7's
/// `verify-full` (#521) — in either form libpq accepts: the URL form's
/// query block (`postgres://…/db?sslmode=require&sslrootcert=%2Fca.pem`) and the keyword/block
/// form (`host=h port=1 sslmode=require`). Both values come back percent-decoded the way
/// [`crate::config`] encodes them (its `encode` is what puts `%XX` in a `<NAME>_TLS_CA` path); the
/// DSN that is returned has the two parameters removed and everything else left exactly as it was,
/// so `tokio_postgres::Config` parses a string it understands.
///
/// The keys are matched case-insensitively because libpq's parameter names are, and a repeated key
/// keeps the last value — PostgreSQL's own rule for a DSN that names a parameter twice.
pub(crate) fn split_tls_params(dsn: &str) -> (String, Option<String>, Option<String>) {
    // The URL form: parameters after the first `?` of a `postgres://` / `postgresql://` string.
    if let Some(scheme_end) = dsn.find("://") {
        let scheme = dsn[..scheme_end].trim();
        let url =
            scheme.eq_ignore_ascii_case("postgres") || scheme.eq_ignore_ascii_case("postgresql");
        if url {
            let Some((base, query)) = dsn.split_once('?') else {
                return (dsn.to_string(), None, None);
            };
            let mut kept = Vec::new();
            let (mut mode, mut root) = (None, None);
            for p in query.split('&') {
                match take_param(p) {
                    Param::Mode(v) => mode = Some(v),
                    Param::Root(v) => root = Some(v),
                    Param::Other => kept.push(p),
                }
            }
            if mode.is_none() && root.is_none() {
                return (dsn.to_string(), None, None);
            }
            let rest = if kept.is_empty() {
                base.to_string()
            } else {
                format!("{base}?{}", kept.join("&"))
            };
            return (rest, mode, root);
        }
    }
    // The keyword/value form: space-separated `key=value` blocks.
    let mut kept = Vec::new();
    let (mut mode, mut root) = (None, None);
    for p in dsn.split_whitespace() {
        match take_param(p) {
            Param::Mode(v) => mode = Some(v),
            Param::Root(v) => root = Some(v),
            Param::Other => kept.push(p),
        }
    }
    if mode.is_none() && root.is_none() {
        return (dsn.to_string(), None, None);
    }
    (kept.join(" "), mode, root)
}

/// What one DSN parameter turned out to be.
enum Param {
    Mode(String),
    Root(String),
    Other,
}

/// One `key=value` piece of a DSN's parameter block, matched case-insensitively (libpq's own rule
/// for parameter names) and percent-decoded for the two values the source reads itself.
fn take_param(p: &str) -> Param {
    let Some((k, v)) = p.split_once('=') else {
        return Param::Other;
    };
    if k.eq_ignore_ascii_case("sslmode") {
        Param::Mode(crate::secrets::percent_decode(v))
    } else if k.eq_ignore_ascii_case("sslrootcert") {
        Param::Root(crate::secrets::percent_decode(v))
    } else {
        Param::Other
    }
}

/// The rustls `ClientConfig` with the `ring` provider named explicitly (one provider, D11):
/// the webpki roots by default, the DSN's `sslrootcert` file when given.
///
/// `pub` (and re-exported from `target::postgres`, the module that is public in the service shape)
/// so the integration harness opens a PostgreSQL connection with the SAME trust rules the engine
/// does: a managed PostgreSQL runs `rds.force_ssl=1`, so a second, looser definition of "trusted"
/// somewhere else would decide a managed row by which caller happened to connect first.
pub fn client_config(rootcert: Option<&str>) -> Result<rustls::ClientConfig> {
    use rustls::pki_types::CertificateDer;
    let mut roots = rustls::RootCertStore::empty();
    match rootcert {
        Some(path) => {
            let pem =
                std::fs::read(path).with_context(|| format!("reading sslrootcert `{path}`"))?;
            for cert in rustls_pemfile::certs(&mut std::io::Cursor::new(pem)) {
                let cert = cert.with_context(|| format!("parsing sslrootcert `{path}`"))?;
                roots.add(CertificateDer::from(cert.to_vec()))?;
            }
            if roots.is_empty() {
                bail!("sslrootcert `{path}` contains no certificate");
            }
        }
        None => {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
    }
    // `ring::default_provider` was deprecated in rustls 0.23.48 with the single note "no
    // support for post-quantum algorithms" — there is no non-deprecated way to build THIS
    // provider: its ring `WebPkiSupportedAlgorithms` table and SecureRandom/KeyProvider
    // impls are private, and rustls itself silences the lint at every ring call site.
    // lazyview keeps ring deliberately (lv-super ruling 2026-12-03, S2a-tls option 4): ONE
    // provider, and the tree stays aws-lc-free for the static musl build (no C/cmake
    // toolchain). Post-quantum key exchange (X25519MLKEM768) needs aws-lc-rs or an
    // ML-KEM-capable ring — owner decision, tracked in #630.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    Ok(
        rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::split_tls_params;

    /// What the DSN splitter must never do: lose a parameter the parse depends on, or leave a
    /// `verify-full` behind for tokio-postgres to choke on (#521, the target's open issue). Both
    /// libpq forms are checked, and a DSN with neither parameter comes back byte-identical.
    #[test]
    fn split_tls_params_leaves_everything_else_as_it_was() {
        let untouched = "postgres://lv:lv@db.internal:6432/lvtest?application_name=lvsrc";
        let (dsn, mode, root) = split_tls_params(untouched);
        assert_eq!(
            dsn, untouched,
            "a DSN with no TLS parameters is not rewritten"
        );
        assert!(mode.is_none() && root.is_none());

        let (dsn, mode, root) = split_tls_params(
            "postgres://lv:lv@h/db?sslmode=verify-full&application_name=lvsrc&sslrootcert=%2Ftmp%2Fca.pem",
        );
        assert_eq!(mode.as_deref(), Some("verify-full"));
        assert_eq!(root.as_deref(), Some("/tmp/ca.pem"));
        assert_eq!(dsn, "postgres://lv:lv@h/db?application_name=lvsrc");
        // tokio-postgres parses what is left (this is the whole point of the split).
        tokio_postgres::Config::from_str(&dsn).expect("the rest of the DSN still parses");

        // Keyword/value form, both parameters, in the middle of the block.
        let (dsn, mode, root) = split_tls_params(
            "host=db.internal port=5432 user=lv dbname=db sslmode=require options=-c%20DateStyle%3DISO",
        );
        assert_eq!(mode.as_deref(), Some("require"));
        assert!(root.is_none());
        assert_eq!(
            dsn,
            "host=db.internal port=5432 user=lv dbname=db options=-c%20DateStyle%3DISO"
        );

        // A query block that holds nothing else loses its `?` (an empty query is not a parameter).
        let (dsn, mode, _) =
            split_tls_params("postgres://lv:lv@h/db?sslmode=require&sslmode=verify-full");
        assert_eq!(mode.as_deref(), Some("verify-full"), "the last one wins");
        assert_eq!(dsn, "postgres://lv:lv@h/db");
    }
}
