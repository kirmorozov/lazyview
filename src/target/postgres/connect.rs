//! The PostgreSQL connection (PR T1): the driver task, the rustls connector and the session.
//! rustls with the `ring` provider built explicitly — the crate's `with_webpki_roots()` would
//! use the process-default provider, which belongs to `mysql_async`; building it here keeps
//! one crypto provider (the one in Cargo.lock) and no OpenSSL (D11).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::{session_setup, PgConn};

impl PgConn {
    /// Connects and applies the session settings of [`session_setup`] on the new connection.
    pub(crate) async fn connect(
        dsn: &str,
        lock_wait_s: u64,
        connect_timeout: Duration,
    ) -> Result<PgConn> {
        // `sslrootcert` is a libpq parameter tokio-postgres does not parse (config.rs maps
        // `<NAME>_TLS_CA` onto it, D11), and `sslmode=verify-full` — what `LAZYVIEW_TLS=verify-full`
        // maps onto — is a value tokio-postgres 0.7 rejects at parse time, before TLS (#521). Both
        // are read here and stripped before the DSN reaches the driver; the TLS policy they name is
        // applied on the rustls connector instead (see [`parse_target_dsn`]).
        let (dsn, policy, rootcert) = parse_target_dsn(dsn)?;
        // `Disable` never reaches the connector (tokio-postgres sends no `SSLRequest`), so its
        // (pointless) `sslrootcert` file is not read. Every verified mode builds the verifying
        // config from the DSN's `sslrootcert`, the webpki roots otherwise.
        let rootcert = match policy {
            TlsPolicy::Disable => None,
            _ => rootcert.as_deref(),
        };
        let tls = MakeRustlsConnect::new(client_config(rootcert)?);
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
        Ok(PgConn { client, pid, dsn })
    }
}

/// The TLS policy a PostgreSQL target DSN's `sslmode` asks for, applied on the rustls connector
/// rather than by `tokio-postgres`, which understands only `disable | prefer | require` and rejects
/// every other `sslmode` value at parse time (#521):
///
/// - `Disable` — plaintext. `sslmode=disable` stays in the DSN, so `tokio-postgres` sends no
///   `SSLRequest` and never reaches the connector.
/// - `Require` — TLS is mandatory and the [`client_config`] verifies the certificate chain
///   (`sslrootcert`, else the webpki roots) *and* the host name. Both `require` and `verify-full`
///   name this: libpq calls chain-plus-host-name verification `verify-full`, `tokio-postgres` has
///   no such mode, so both map onto `require` on the wire and the verification is the connector's.
/// - `Prefer` — TLS when the server offers it, still verified; `tokio-postgres` then falls back to
///   plaintext (its default, and what the cleartext startup `WARN` is about). A DSN with no
///   `sslmode`, and `sslmode=prefer`, both land here.
///
/// `verify-ca` (the chain without the host-name check) is refused: lazyview never opens an
/// unverified PostgreSQL target connection — there is no code path here that installs an
/// accepting verifier — so the mode is refused with a clear message instead of silently connecting
/// unverified or silently doing `verify-full`. An unknown `sslmode` is refused for the same reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TlsPolicy {
    Disable,
    Prefer,
    Require,
}

/// Reads the target DSN into the pieces the connect needs: the DSN to hand `tokio-postgres` (with
/// `sslrootcert` and the original `sslmode` removed, and a value it accepts re-appended when the
/// policy names TLS on), the [`TlsPolicy`] the original `sslmode` asked for, and the percent-decoded
/// `sslrootcert` path (if any). This is the one place the target's TLS parameters are interpreted.
fn parse_target_dsn(dsn: &str) -> Result<(String, TlsPolicy, Option<String>)> {
    let (mut d, rootcert, sslmode) = split_tls_params(dsn);
    let (policy, keep) = tls_policy(sslmode.as_deref())?;
    if let Some(m) = keep {
        d.push(if d.contains('?') { '&' } else { '?' });
        d.push_str("sslmode=");
        d.push_str(m);
    }
    Ok((d, policy, rootcert))
}

/// Maps a DSN's (already lower-cased) `sslmode` onto a [`TlsPolicy`] and the `sslmode` value to
/// re-append for `tokio-postgres` (`None` leaves the DSN without one, which is `prefer` — its
/// default). `verify-ca` and any unknown value are refused: see [`TlsPolicy`].
fn tls_policy(sslmode: Option<&str>) -> Result<(TlsPolicy, Option<&'static str>)> {
    Ok(match sslmode {
        None | Some("prefer") => (TlsPolicy::Prefer, None),
        Some("disable") => (TlsPolicy::Disable, Some("disable")),
        Some("require") => (TlsPolicy::Require, Some("require")),
        // libpq's verify-full is exactly what the verifying rustls config does, so both name
        // `Require`; `require` reaches the driver as `require`, and `verify-full` is rewritten to
        // it (tokio-postgres 0.7 would reject the literal `verify-full`, #521).
        Some("verify-full") | Some("verify_full") => (TlsPolicy::Require, Some("require")),
        Some(m @ ("verify-ca" | "verify_ca" | "verify-ca-cert" | "verify_ca_cert")) => {
            bail!(
                "sslmode={m} is not supported for a PostgreSQL target: lazyview never opens a \
                 connection that skips the host-name check (use verify-full, or require)"
            )
        }
        Some(other) => bail!(
            "invalid sslmode `{other}` for a PostgreSQL target: expected disable, prefer, require \
             or verify-full"
        ),
    })
}

/// Pulls `sslrootcert=<path>` and `sslmode=<mode>` (and only them) out of the DSN's parameter
/// block; the path is percent-decoded the way `src/config.rs`'s `encode` writes it, and `sslmode`
/// is a keyword so it is lower-cased for the match. The DSN comes back without those two
/// parameters; every other parameter keeps its place.
fn split_tls_params(dsn: &str) -> (String, Option<String>, Option<String>) {
    let (base, query) = match dsn.split_once('?') {
        Some((base, query)) => (base, Some(query)),
        None => (dsn, None),
    };
    let mut kept = Vec::new();
    let mut rootcert = None;
    let mut sslmode = None;
    if let Some(query) = query {
        for p in query.split('&') {
            if let Some(v) = p.strip_prefix("sslrootcert=") {
                rootcert = Some(percent_decode(v));
            } else if let Some(v) = p.strip_prefix("sslmode=") {
                sslmode = Some(v.to_ascii_lowercase());
            } else {
                kept.push(p);
            }
        }
    }
    let d = if kept.is_empty() {
        base.to_string()
    } else {
        format!("{base}?{}", kept.join("&"))
    };
    (d, rootcert, sslmode)
}

/// The rustls `ClientConfig` with the `ring` provider named explicitly (one provider, D11):
/// the webpki roots by default, the DSN's `sslrootcert` file when given. It always verifies the
/// chain and the host name — lazyview has no unverified PostgreSQL target connection.
fn client_config(rootcert: Option<&str>) -> Result<rustls::ClientConfig> {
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

/// The `%XX` form `src/config.rs`'s `encode` produces (a file path is otherwise literal).
fn percent_decode(s: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The DSN `tokio_postgres::connect` actually receives and the policy it names, for a target
    /// DSN: `sslrootcert` and the original `sslmode` are gone, and a `tokio-postgres`-legal
    /// `sslmode` is re-appended only when the policy turns TLS on.
    fn parsed(dsn: &str) -> (String, TlsPolicy, Option<String>) {
        parse_target_dsn(dsn).expect("parses")
    }

    #[test]
    fn sslmode_disable_is_disable_and_stays_in_the_dsn() {
        let (d, policy, root) = parsed("postgres://lv@h/d?sslmode=disable");
        assert_eq!(policy, TlsPolicy::Disable);
        assert_eq!(d, "postgres://lv@h/d?sslmode=disable");
        assert_eq!(root, None);
    }

    #[test]
    fn sslmode_require_is_mandatory_tls() {
        let (d, policy, root) = parsed("postgres://lv@h/d?sslmode=require");
        assert_eq!(policy, TlsPolicy::Require);
        // The DSN `tokio_postgres` sees keeps `require`, which it parses.
        assert_eq!(d, "postgres://lv@h/d?sslmode=require");
        assert_eq!(root, None);
    }

    #[test]
    fn sslmode_verify_full_is_rewritten_to_require() {
        // The #521 case: `verify-full` reaches `tokio-postgres` as `require` (which it parses), and
        // the connector does the chain + host-name verification `verify-full` names.
        let (d, policy, root) = parsed("postgres://lv@h/d?sslmode=verify-full");
        assert_eq!(policy, TlsPolicy::Require);
        assert_eq!(d, "postgres://lv@h/d?sslmode=require");
        assert_eq!(root, None);
    }

    #[test]
    fn sslmode_prefer_and_no_sslmode_are_prefer() {
        // `prefer` is dropped (the driver default is prefer); a DSN without `sslmode` is unchanged.
        let (d, policy, _) = parsed("postgres://lv@h/d?sslmode=prefer");
        assert_eq!(policy, TlsPolicy::Prefer);
        assert_eq!(d, "postgres://lv@h/d");
        let (d, policy, _) = parsed("postgres://lv@h/d");
        assert_eq!(policy, TlsPolicy::Prefer);
        assert_eq!(d, "postgres://lv@h/d");
    }

    #[test]
    fn sslmode_is_matched_case_insensitively() {
        for (raw, want) in [
            ("VERIFY-FULL", TlsPolicy::Require),
            ("Require", TlsPolicy::Require),
            ("DISABLE", TlsPolicy::Disable),
            ("Prefer", TlsPolicy::Prefer),
        ] {
            let (_, policy, _) = parsed(&format!("postgres://lv@h/d?sslmode={raw}"));
            assert_eq!(policy, want, "{raw}");
        }
    }

    #[test]
    fn sslmode_verify_ca_is_refused() {
        // Chain-without-host-name has no place on a PostgreSQL target: refused, not downgraded.
        for raw in ["verify-ca", "verify_ca", "verify-ca-cert", "verify-ca-cert"] {
            let e = parse_target_dsn(&format!("postgres://lv@h/d?sslmode={raw}"))
                .expect_err("verify-ca must be refused");
            assert!(
                e.to_string().contains("host-name check"),
                "{raw}: unexpected error {e}"
            );
        }
    }

    #[test]
    fn sslmode_unknown_is_refused() {
        // No unverified mode: a value the target does not know is refused, never defaulted to clear.
        for raw in ["allow", "required", "", "verify"] {
            let e = parse_target_dsn(&format!("postgres://lv@h/d?sslmode={raw}"))
                .expect_err("unknown sslmode must be refused");
            assert!(
                e.to_string().contains("invalid sslmode"),
                "{raw:?}: unexpected error {e}"
            );
        }
    }

    #[test]
    fn sslrootcert_is_stripped_and_percent_decoded() {
        // config.rs `encode`s the CA path; here it is read back and removed from the DSN.
        let (d, policy, root) =
            parsed("postgres://lv@h/d?sslrootcert=%2Fetc%2Fca%20dir%2Frds.pem&sslmode=verify-full");
        assert_eq!(policy, TlsPolicy::Require);
        assert_eq!(root.as_deref(), Some("/etc/ca dir/rds.pem"));
        // only the two TLS parameters go; the re-appended sslmode names the policy.
        assert_eq!(d, "postgres://lv@h/d?sslmode=require");
    }

    #[test]
    fn other_parameters_keep_their_place_and_order() {
        // The strip must not disturb any other parameter, wherever `sslmode` / `sslrootcert` sit.
        let (d, _, root) = parsed(
            "postgres://lv@h/d?application_name=lv&sslmode=verify-full&sslrootcert=%2Fca.pem&connect_timeout=5",
        );
        assert_eq!(root.as_deref(), Some("/ca.pem"));
        // `sslmode` and `sslrootcert` gone (order preserved), `require` re-appended at the end.
        assert_eq!(
            d,
            "postgres://lv@h/d?application_name=lv&connect_timeout=5&sslmode=require"
        );
    }

    #[test]
    fn sslrootcert_without_a_mode_is_still_read() {
        // A CA with no explicit `sslmode` (config.rs implies verify-full from a CA, but a raw DSN
        // can carry only the CA): the path is still lifted out, and the policy is the driver's
        // prefer (verified when TLS is negotiated).
        let (d, policy, root) = parsed("postgres://lv@h/d?sslrootcert=%2Fca.pem");
        assert_eq!(policy, TlsPolicy::Prefer);
        assert_eq!(root.as_deref(), Some("/ca.pem"));
        assert_eq!(d, "postgres://lv@h/d");
    }

    #[test]
    fn empty_and_bare_dsn_are_untouched() {
        let (d, policy, root) = parsed("postgres://lv@h/d");
        assert_eq!(policy, TlsPolicy::Prefer);
        assert_eq!(root, None);
        assert_eq!(d, "postgres://lv@h/d");
    }

    // -------------------------------------------------------------------------------------------
    // The integration leg (issue #521): against a TLS-enabled PostgreSQL server. `verify-full`
    // connects (it did not before: `finish_pg_dsn` wrote `sslmode=verify-full`, which
    // `tokio-postgres` rejected at parse time), and a wrong host name is refused — which also
    // proves the connect is really verified (an unverified or plaintext path would accept both).
    //
    // Gated on the server the CI `integration-pg` job starts (`pg16-tls`):
    //   LAZYVIEW_TEST_PG_TLS_DSN  postgres://lv:lv@localhost:<port>/lvtest  (the cert names localhost)
    //   LAZYVIEW_TEST_PG_TLS_CA   the server's self-signed certificate (it is its own CA)
    // Unset (a local `cargo test --lib`, the fmt/clippy/lib gate) the two legs print SKIP and pass:
    // the DSN split every `sslmode` value above is the part that needs no server. The CI TLS step
    // sets `LAZYVIEW_TEST_REQUIRE_PG_TLS=1`, where the same missing env is a failure, not a skip —
    // the strict switch the PostgreSQL target legs use through `LAZYVIEW_TEST_REQUIRE_PG`
    // (tests/common/pg.rs): a step that dropped its env block must read red, never green as a skip.
    // -------------------------------------------------------------------------------------------

    /// The TLS server's base DSN (host `localhost`) and CA path, or `None` after printing a SKIP
    /// line when not configured — unless `LAZYVIEW_TEST_REQUIRE_PG_TLS=1`, where a missing env
    /// panics instead (the strict switch `tests/common/pg.rs` uses for `LAZYVIEW_TEST_REQUIRE_PG`).
    fn tls_server(test: &str) -> Option<(String, String)> {
        let base = std::env::var("LAZYVIEW_TEST_PG_TLS_DSN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let ca = std::env::var("LAZYVIEW_TEST_PG_TLS_CA")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        match (base, ca) {
            (Some(base), Some(ca)) => Some((base, ca)),
            _ if std::env::var("LAZYVIEW_TEST_REQUIRE_PG_TLS").is_ok_and(|v| v.trim() == "1") => {
                panic!(
                    "{test}: LAZYVIEW_TEST_REQUIRE_PG_TLS=1 but LAZYVIEW_TEST_PG_TLS_DSN / \
                     LAZYVIEW_TEST_PG_TLS_CA is unset (the TLS leg must run for real here)"
                );
            }
            _ => {
                eprintln!("SKIP {test}: LAZYVIEW_TEST_PG_TLS_DSN / LAZYVIEW_TEST_PG_TLS_CA unset");
                None
            }
        }
    }

    /// Replaces the host of a `postgres://[user[:pw]@]HOST[:port]/db` DSN, leaving the credentials,
    /// port and database (the TLS legs reach one server under two names: `localhost`, which the
    /// certificate names, and `127.0.0.1`, which it does not).
    fn swap_host(dsn: &str, host: &str) -> String {
        let (scheme, rest) = dsn.split_once("://").expect("a postgres:// DSN");
        // The authority is up to the first `/`, `?` or `#`; the host is the part after the last `@`.
        let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(auth_end);
        let host_start = authority.rfind('@').map(|i| i + 1).unwrap_or(0);
        let before_host = &authority[..host_start];
        let after_host = authority[host_start..]
            .find(':')
            .map_or("", |i| &authority[host_start + i..]); // the `:port`, if any
        format!("{scheme}://{before_host}{host}{after_host}{tail}")
    }

    /// The `%XX` form `src/config.rs`'s `encode` writes, so `percent_decode` reads the CA path back.
    fn encode_simple(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        for b in s.as_bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                    out.push(*b as char)
                }
                _ => out.push_str(&format!("%{b:02X}")),
            }
        }
        out
    }

    #[tokio::test]
    async fn verify_full_connects_to_a_tls_server() {
        let Some((base, ca)) = tls_server("verify_full_connects_to_a_tls_server") else {
            return;
        };
        let dsn = format!(
            "{base}?sslmode=verify-full&sslrootcert={}",
            encode_simple(&ca)
        );
        let conn = PgConn::connect(&dsn, 0, Duration::from_secs(10))
            .await
            .expect(
                "LAZYVIEW_TLS=verify-full must connect to a TLS server whose CA is trusted and \
                     whose host name the certificate names (the #521 regression)",
            );
        drop(conn);
    }

    #[tokio::test]
    async fn verify_full_refuses_a_wrong_host_name() {
        let Some((base, ca)) = tls_server("verify_full_refuses_a_wrong_host_name") else {
            return;
        };
        // The certificate names only `localhost`; reaching the same server as `127.0.0.1` (an IP with
        // no IP SAN on the certificate) must be refused by the host-name check. A connect that was
        // silently unverified or fell back to plaintext would wrongly accept it.
        let bad = swap_host(&base, "127.0.0.1");
        let dsn = format!(
            "{bad}?sslmode=verify-full&sslrootcert={}",
            encode_simple(&ca)
        );
        let e = match PgConn::connect(&dsn, 0, Duration::from_secs(10)).await {
            Ok(_) => panic!(
                "verify-full must refuse a host the certificate does not name, but it connected"
            ),
            Err(e) => e,
        };
        let chain = format!("{e:#}").to_ascii_lowercase();
        assert!(
            chain.contains("invalid peer certificate")
                || chain.contains("certnotvalidforname")
                || chain.contains("not valid for")
                || chain.contains("certificate"),
            "expected a certificate / host-name refusal, got: {chain}"
        );
    }
}
