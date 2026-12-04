//! The rustls client configuration both PostgreSQL halves build their TLS session from (D11).
//!
//! One file, one builder, two callers: the target (`src/target/postgres/connect.rs`) and the
//! walsender source (`src/pgsrc/walsender.rs`). They must speak the same TLS rules — the source's
//! row is explicit that it uses "the same sslmode/root-cert rules the PG TARGET already uses" —
//! and two copies of the rules drift. The builder names the `ring` provider explicitly rather
//! than taking the process default: `rustls::ClientConfig::builder()` would use whatever
//! `CryptoProvider` the process settled on, which belongs to `mysql_async`, and a second provider
//! in the tree is what broke MySQL-family TLS in CI run 46887816894 (the full story is the
//! `pgwire-replication` comment in [`Cargo.toml`](../../Cargo.toml)). `cargo tree` carries no
//! `aws-lc-rs`; nothing here may add one.

use std::sync::Arc;

use anyhow::{bail, Context, Result};

/// The rustls `ClientConfig` with the `ring` provider named explicitly (one provider, D11):
/// the webpki roots by default, the DSN's `sslrootcert` file when given.
pub(crate) fn client_config(rootcert: Option<&str>) -> Result<rustls::ClientConfig> {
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
    Ok(rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_root_certificates(roots)
    .with_no_client_auth())
}

/// Pulls `sslrootcert=<path>` (and only it) out of the DSN's parameter block; the path is
/// percent-decoded the way `src/config.rs` encodes it.
pub(crate) fn split_sslrootcert(dsn: &str) -> (std::borrow::Cow<'_, str>, Option<String>) {
    let Some((base, query)) = dsn.split_once('?') else {
        return (dsn.into(), None);
    };
    let mut kept = Vec::new();
    let mut root = None;
    for p in query.split('&') {
        match p.strip_prefix("sslrootcert=") {
            Some(v) => root = Some(percent_decode(v)),
            None => kept.push(p),
        }
    }
    if root.is_none() {
        return (dsn.into(), None);
    }
    let d = if kept.is_empty() {
        base.to_string().into()
    } else {
        format!("{base}?{}", kept.join("&")).into()
    };
    (d, root)
}

/// The `%XX` form `src/config.rs`'s `encode` produces (a file path is otherwise literal). Also
/// used by the source's DSN reading (`src/pgsrc/transport.rs`, `split_tls_params`), so one decoder
/// reads what one encoder wrote.
pub(crate) fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
