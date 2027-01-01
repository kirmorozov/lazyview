//! The PostgreSQL connection (PR T1): the driver task, the rustls connector, the session and the
//! TARGET's version floor.
//! rustls with the `ring` provider built explicitly — the crate's `with_webpki_roots()` would
//! use the process-default provider, which belongs to `mysql_async`; building it explicitly keeps
//! one crypto provider (the one in Cargo.lock) and no OpenSSL (D11). The `ClientConfig` itself
//! comes from `crate::tls`, the builder the walsender source shares, and this file is where a
//! target DSN's `sslmode` becomes a [`TlsPolicy`] (#521).
//!
//! Two connects, because two roles meet this module:
//! - [`PgConn::connect_target`] is the one lazyview uses for a server it WRITES to as a target. It
//!   is [`PgConn::connect`] plus the owner's floor for a TARGET (2026-12-06: "we dont need to
//!   support <17 target"), stated once at [`MIN_TARGET_MAJOR`] and enforced by
//!   [`check_target_version`]: a server below it is refused with the version it reported and the
//!   floor, and nothing below the floor has a code path — no branch on the major, no degraded
//!   mode, no fallback.
//! - [`PgConn::connect`] is the bare session, for the two roles that are not a target: the
//!   PostgreSQL source's catalog read (`src/pgsrc/stream.rs`, whose own floor is
//!   `pgsrc::transport::MIN_SOURCE_MAJOR`) and the control store's advisory-lock session
//!   (`src/coord.rs`, whose PG 14 floor is its `MIN_PG_SERVER_VERSION`, a capability question about
//!   `idle_session_timeout` and not a support rule). Neither is a target, so neither inherits the
//!   target's floor, and none of the three rules is written in the other's words.

use std::sync::atomic::AtomicBool;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::{session_setup, PgConn};

impl PgConn {
    /// Connects and applies the session settings of [`session_setup`] on the new connection.
    /// `row_lock_wait` is the #416 row-lock bound of a session that carries TARGET WRITES
    /// (see [`session_setup`]); the bare session — the fence's connect, the control store's
    /// lock, the source's catalog — passes `None`.
    pub(crate) async fn connect(
        dsn: &str,
        lock_wait_s: u64,
        row_lock_wait: Option<Duration>,
        connect_timeout: Duration,
    ) -> Result<PgConn> {
        // `sslrootcert` is a libpq parameter tokio-postgres does not parse (config.rs maps
        // `<NAME>_TLS_CA` onto it, D11), and `sslmode=verify-full` — what `LAZYVIEW_TLS=verify-full`
        // maps onto — is a value tokio-postgres 0.7 rejects at parse time, before TLS (#521). Both
        // are read here and stripped before the DSN reaches the driver; the TLS policy they name is
        // applied on the rustls connector instead (see [`parse_target_dsn`]). The config itself is
        // the one the walsender source builds from too (`crate::tls`, S2a-tls): one definition of
        // the rules, one provider.
        let (dsn, policy, rootcert) = parse_target_dsn(dsn)?;
        // `Disable` never reaches the connector (tokio-postgres sends no `SSLRequest`), so its
        // (pointless) `sslrootcert` file is not read. Every verified mode builds the verifying
        // config from the DSN's `sslrootcert`, the webpki roots otherwise.
        let rootcert = match policy {
            TlsPolicy::Disable => None,
            _ => rootcert.as_deref(),
        };
        let tls = MakeRustlsConnect::new(crate::tls::client_config(rootcert)?);
        // Boxed, as mysql_async boxes its own: inline, the driver's connect (4.4 KB) is the largest
        // part of every future that may have to dial, on every path to a target, whatever its family.
        let dial = Box::pin(tokio_postgres::connect(&dsn, tls));
        let (client, connection) = tokio::time::timeout(connect_timeout, dial)
            .await
            .map_err(|_| {
                // The typed Timeout the liveness rule walks (the MySQL arm of
                // `crate::target::Kind::connect` answers the same): `supervisor::while_answering`
                // gives up on a statement only when its probe's failure IS a Timeout, so a plain
                // error here reads as "the peer answered" and a black-holed target would own the
                // swap/build forever — the parity defect the chaos twin
                // `chaos_tgt_pg_blackhole_mid_swap_full` is the live proof of (lv-super's ruling
                // 2026-12-14: PostgreSQL gets the same hardening as MySQL). Pinned by
                // `connect_timeout_is_a_classified_timeout` below.
                anyhow::Error::new(crate::supervisor::Timeout(connect_timeout)).context(format!(
                    "connecting to the PostgreSQL target: timed out after {connect_timeout:?}"
                ))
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
            .try_get::<_, i32>(0)
            .context("reading pg_backend_pid() result")?;
        for stmt in session_setup(lock_wait_s, row_lock_wait) {
            client
                .execute(&stmt, &[])
                .await
                .with_context(|| format!("applying the session setting `{stmt}`"))?;
        }
        // The server's own version, read once here instead of per write (`write_opts` used to ask
        // on every batch): the same statement the source reads on its walsender session
        // (`pgsrc::transport::read_server_version`) because it is the same question, and the one
        // number both the target floor below and the write path's `WriteOpts` decide on.
        let version: i64 = client
            .query_one("SELECT current_setting('server_version_num')::int8", &[])
            .await
            .context("reading server_version_num on the new connection")?
            .try_get::<_, i64>(0)
            .context("reading server_version_num column")?;
        let server_version_num = u32::try_from(version)
            .with_context(|| format!("server_version_num `{version}` is not a version number"))?;
        Ok(PgConn {
            client,
            pid,
            dsn,
            server_version_num,
            session_open: AtomicBool::new(false),
            reads: None,
        })
    }

    /// [`PgConn::connect`] plus the owner's floor for a TARGET: a server below
    /// [`MIN_TARGET_MAJOR`] is refused with the version it reported, before the caller writes a
    /// byte to it. This is the connect every target path uses — [`crate::target::Kind::connect`]
    /// and the write pool's [`PgPool::conn`](super::PgPool::conn) — while the source's catalog
    /// session and the control store's lock session keep the bare [`PgConn::connect`] and their own
    /// rules (see this module's header).
    pub(crate) async fn connect_target(
        dsn: &str,
        lock_wait_s: u64,
        row_lock_wait: Option<Duration>,
        connect_timeout: Duration,
    ) -> Result<PgConn> {
        let conn = Self::connect(dsn, lock_wait_s, row_lock_wait, connect_timeout).await?;
        check_target_version(conn.server_version_num)?;
        tracing::debug!(
            dsn = %crate::config::safe_dsn(&conn.dsn),
            server_version_num = conn.server_version_num,
            "connected to a PostgreSQL target"
        );
        Ok(conn)
    }
}

/// The lowest PostgreSQL major lazyview will act as a **TARGET** against (owner, 2026-12-06:
/// "we dont need to support <17 target"). A separate rule from the source's
/// [`crate::pgsrc::transport::MIN_SOURCE_MAJOR`], which the same owner set on the same day for its
/// own reasons: the source reads logical WAL and needs the catalog and slot behaviour 17 introduced,
/// while the target only writes SQL the older majors answer — so the target's floor is a support
/// decision, not a capability one, and it is stated here rather than folded into a shared constant.
/// The two rules agree on 17 today and may move apart on their own.
///
/// below the floor there is no code path at all: nothing branches on the major, nothing degrades,
/// nothing falls back. The refusal in [`check_target_version`] is the whole behaviour, which is why
/// the grid runs 17 and up only (`integration-pg`, `scripts/ci-cells.sh`).
///
/// `pub(crate)` and not `pub` like the source's floor: `MIN_SOURCE_MAJOR` is public because the
/// readiness verdict ([`crate::pgsrc::ha::judge`]) must *name* it to an operator, and nothing on
/// the target side has that need — a target below the floor is refused at connect, here.
pub(crate) const MIN_TARGET_MAJOR: u32 = 17;

/// The floor as a decision on the one number the server reports. `server_version_num` is
/// `major * 10000 + minor` from 10 on (`170000` is 17.0, `160016` is 16.16) and
/// `major * 10000 + minor * 100` before it (`90624` is 9.6), so one integer division names the
/// major the operator has to hear about. A major newer than the grid is accepted, the way the
/// source accepts one: refusing the future would be a second, undocumented floor.
fn check_target_version(server_version_num: u32) -> Result<()> {
    let major = server_version_num / 10000;
    if major < MIN_TARGET_MAJOR {
        let supported = MIN_TARGET_MAJOR;
        bail!(
            "PostgreSQL {major} as a target is not supported yet; supported: {supported} and newer"
        );
    }
    Ok(())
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
///
/// `pub`, and re-exported from `target::postgres`, because the integration harness reads a target
/// DSN's policy with this same function (`tests/common/pg.rs`): the PostgreSQL rows of the weekly
/// AWS matrix are reached over TLS only (`rds.force_ssl=1`), and a second parser next to this one
/// would drift from these rules the first time one of them changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsPolicy {
    Disable,
    Prefer,
    Require,
}

/// Reads the target DSN into the pieces the connect needs: the DSN to hand `tokio-postgres` (with
/// `sslrootcert` and the original `sslmode` removed, and a value it accepts re-appended when the
/// policy names TLS on), the [`TlsPolicy`] the original `sslmode` asked for, and the percent-decoded
/// `sslrootcert` path (if any). This is the one place the target's TLS parameters are interpreted.
pub fn parse_target_dsn(dsn: &str) -> Result<(String, TlsPolicy, Option<String>)> {
    let (mut d, sslmode, rootcert) = crate::tls::split_tls_params(dsn);
    // `sslmode` is a keyword: matched lower-cased.
    let (policy, keep) = tls_policy(sslmode.map(|m| m.to_ascii_lowercase()).as_deref())?;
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
        // And the key, libpq's rule (the split the source makes too, `crate::tls`).
        let (d, policy, _) = parsed("postgres://lv@h/d?SSLMode=verify-full");
        assert_eq!(
            (d.as_str(), policy),
            ("postgres://lv@h/d?sslmode=require", TlsPolicy::Require)
        );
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

    /// The floor as the owner stated it (2026-12-06: "we dont need to support <17 target"), on the
    /// number a real server answers: pg16.16 is `160016` and is refused with the text the operator
    /// reads, and every major from the floor up — the grid's 17/18/19 and the majors after them — is
    /// accepted by the same call. The refusal is the whole behaviour below the floor: there is no
    /// fallback to test, because there is no fallback to run, and no pg16 server to hand the
    /// question to — `integration-pg` runs 17 and up.
    #[test]
    fn the_target_floor_refuses_16_and_accepts_17() {
        let e = check_target_version(160016).unwrap_err().to_string();
        assert_eq!(
            e, "PostgreSQL 16 as a target is not supported yet; supported: 17 and newer",
            "the refusal, word for word"
        );
        // Each major names itself, in both spellings PostgreSQL has ever used for the number
        // (`140018` is 14.18, `90624` is 9.6), so the operator is never told about a major the
        // server did not report.
        for (num, major) in [(90624, "9"), (140018, "14"), (150013, "15"), (160000, "16")] {
            let e = check_target_version(num).unwrap_err().to_string();
            assert!(
                e.starts_with(&format!(
                    "PostgreSQL {major} as a target is not supported yet"
                )),
                "server_version_num {num}: {e}"
            );
            assert!(
                e.ends_with("; supported: 17 and newer"),
                "server_version_num {num}: {e}"
            );
        }
        for num in [170000, 170004, 180002, 190000, 200000] {
            check_target_version(num)
                .unwrap_or_else(|e| panic!("server_version_num {num} is a supported target: {e}"));
        }
    }

    // -------------------------------------------------------------------------------------------
    // The integration leg (issue #521): against a TLS-enabled PostgreSQL server. `verify-full`
    // connects (it did not before: `finish_pg_dsn` wrote `sslmode=verify-full`, which
    // `tokio-postgres` rejected at parse time), and a wrong host name is refused — which also
    // proves the connect is really verified (an unverified or plaintext path would accept both).
    //
    // Gated on the server the CI `integration-pg` job starts (`pg17-tls`, the one TLS service of
    // `docker-compose.test.yml`):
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
        let conn = PgConn::connect_target(&dsn, 0, None, Duration::from_secs(10))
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
        let e = match PgConn::connect(&dsn, 0, None, Duration::from_secs(10)).await {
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

    /// The MySQL arm of `crate::target::Kind::connect` answers a connect that outlived
    /// `CONNECT_TIMEOUT` with the typed [`crate::supervisor::Timeout`], because
    /// [`crate::supervisor::while_answering`] gives up on a long statement only when its probe's
    /// failure IS that type — any other error is "a peer that refuses something is still
    /// answering". A PostgreSQL connect timeout that stayed a plain error therefore made a
    /// black-holed PostgreSQL target own the swap/build forever instead of failing it at the
    /// liveness bound: the engine parity defect lv-super ruled on 2026-12-14 ("PostgreSQL gets the
    /// same hardening as MySQL"), whose live proof is the chaos twin
    /// `chaos_tgt_pg_blackhole_mid_swap_full` (red before this typing, green after).
    #[tokio::test]
    async fn connect_timeout_is_a_classified_timeout() {
        // The silent server: accept the TCP connection and never answer the startup message. A
        // refused connect or a reset would classify as some other error, so the black hole is a
        // listener that only holds the socket.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port to fake a silent server on");
        let port = listener.local_addr().expect("the bound address").port();
        tokio::spawn(async move {
            loop {
                let (sock, _) = listener.accept().await.expect("the test connection");
                // Hold the session open (the socket moves in) without ever reading or answering:
                // the startup message sits unanswered and the handshake runs into its bound.
                tokio::spawn(async move {
                    let _sock = sock;
                    std::future::pending::<()>().await;
                });
            }
        });
        let e = match PgConn::connect(
            &format!("postgres://lv:lv@127.0.0.1:{port}/db?sslmode=disable"),
            0,
            // Bare session: this fake never reaches the write path, and #416's row-lock bound
            // belongs to a target-write session only (see `connect`'s doc), so it passes `None`.
            None,
            Duration::from_millis(250),
        )
        .await
        {
            Ok(_) => panic!("a server that never answers the startup message must time out"),
            Err(e) => e,
        };
        assert!(
            crate::supervisor::timed_out(&e),
            "a PostgreSQL connect timeout must classify as supervisor::Timeout (the type \
             while_answering walks, by chain, never by message text): {e:#}"
        );
    }
}
