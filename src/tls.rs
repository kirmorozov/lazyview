//! The rustls client configuration both PostgreSQL halves build their TLS session from (D11).
//!
//! One file, one builder, two callers: the target (`src/target/postgres/connect.rs`) and the
//! walsender source (`src/pgsrc/walsender.rs`). They must speak the same TLS rules — the source's
//! row is explicit that it uses "the same sslmode/root-cert rules the PG TARGET already uses" —
//! and two copies of the rules drift. What each side reads OUT of its DSN differs (the target maps
//! `sslmode` onto a `TlsPolicy` in `parse_target_dsn`, the source has its own mode table), so that
//! stays with the caller; what both put INTO rustls is here, and the `%XX` decoding both use is
//! [`crate::secrets::percent_decode`], the inverse of `src/config.rs`'s `encode`. The builder names
//! the `ring` provider explicitly rather than taking the process default:
//! `rustls::ClientConfig::builder()` would use whatever
//! `CryptoProvider` the process settled on, which belongs to `mysql_async`, and a second provider
//! in the tree is what broke MySQL-family TLS in CI run 46887816894 (the full story is the
//! `pgwire-replication` comment in [`Cargo.toml`](../../Cargo.toml)). `cargo tree` carries no
//! `aws-lc-rs`; nothing here may add one.

use std::sync::Arc;

use anyhow::{bail, Context, Result};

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
