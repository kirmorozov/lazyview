//! The harness's own clients speak TLS: the proof that the weekly managed run can reach the
//! databases it is pointed at, on both sides of a leg.
//!
//! Why this needs a test and not only a code read. The AWS matrix (`deploy/cloud-test/aws`)
//! configures every database it deploys to refuse plaintext: its PostgreSQL parameter groups set
//! `rds.force_ssl=1` and the MySQL-family ones set `require_secure_transport=1`
//! (`lib/params.ts`). Until now nothing on the test side could have connected anyway:
//! `tests/common/pg.rs` opened every PostgreSQL session with `tokio_postgres::NoTls`, so a managed
//! row would not have failed loudly — the startup would die in a way no reader would recognise as
//! "your client is plaintext", and the row would bill for its hours regardless. The fix routes the
//! DSN through the *product's* TLS rules. These legs are what proves both halves of that, each
//! assertion made on the server rather than in the client:
//!
//! * **A PostgreSQL session that asks for TLS really gets it.** `pg_stat_ssl.ssl` is true for this
//!   backend, the way `tests/pgsrc_transport.rs` proves it for a source's walsender, so a client
//!   that asked for TLS and then negotiated plaintext cannot pass.
//! * **A MySQL-family session that asks for TLS really gets it.** `Ssl_cipher` is non-empty for this
//!   session — and the sibling leg shows the same server refusing a client that did not ask, so the
//!   cipher is evidence about the DSN parameter (`require_ssl=true`), not about a default.
//! * **Nothing changed for a plain DSN.** The PostgreSQL server, reached with no `sslmode`, reports
//!   `ssl = false`: the servers CI starts for every other PostgreSQL leg keep taking the session they
//!   always took, which is what makes this change additive rather than a silent policy shift.
//! * **The rules are the product's rules.** `sslmode=verify-ca` is refused here with the engine's own
//!   message, and a host the certificate does not name is refused — the two refusals a parser written
//!   next to this one would quietly not make, since the engine has no unverified path at all.
//!
//! What each side's TLS actually is, stated here because it decides how the managed lane is built.
//! The PostgreSQL side verifies with the product's own root store — `sslmode=verify-full`, and no
//! unverified path exists. The MySQL-family side verifies too, and it is the *driver* that does it:
//! `require_ssl=true` builds mysql_async's default `SslOpts`, whose `verify_ca` and
//! `verify_identity` are both on (`opts/mod.rs:995-1010`) against the webpki roots
//! (`io/tls/rustls_io.rs:37-40`), and both are opt-out only (`verify_ca=false`,
//! `verify_identity=false`) — a run that sets them has stopped authenticating the database it is
//! reading, which is why nothing in `deploy/cloud-test/aws` composes them. The crate's own TLS is
//! also not the crate that verifies our *source* walsender sessions: `pgwire-replication`'s modes
//! install a `NoVerifier` (`Cargo.toml:52-67`), which is exactly why that path is ours
//! (`src/pgsrc/walsender.rs`) and why this file tests the two families separately.
//!
//! Gated like the product's TLS legs, on the same variables CI already uses
//! (`LAZYVIEW_TEST_PG_TLS_DSN` + `LAZYVIEW_TEST_PG_TLS_CA`, from `scripts/pg-tls-cert.sh` and the
//! `pg17-tls` service of `docker-compose.test.yml` — the grid's one TLS-enabled PostgreSQL server,
//! which this file's target half and the source's walsender leg both boot from, plus
//! `LAZYVIEW_TEST_MYSQL_TLS_DSN`
//! for the MySQL-family half): without them the legs print a SKIP, and with
//! `LAZYVIEW_TEST_REQUIRE_PG_TLS=1` (or `LAZYVIEW_TEST_REQUIRE_PG=1`) a missing pair fails instead.
//!
//! The MySQL-family server is a `mysql:8.4` started with `--require-secure-transport=ON`, and the
//! local DSN carries `verify_ca=false&verify_identity=false` for one reason only: the server's
//! certificate is the one `mysqld` self-signs at first boot, which is chained to nothing the webpki
//! bundle knows. A managed row needs neither switch — Amazon's CA is in that bundle — and the run's
//! entrypoint must not compose them: they are the two ways to read a database without knowing which
//! database it is.

mod common;

use anyhow::Result;
use common::pg;
use mysql_async::prelude::Queryable;

/// The TLS pair this leg needs, and the require switches that turn a missing pair into a failure:
/// the same pair and the same switches `tests/pgsrc_transport.rs` and
/// `src/target/postgres/connect.rs` use, so one server and one certificate serve every TLS leg.
fn tls_server_or_skip(test: &str) -> Option<(String, String)> {
    let dsn = std::env::var("LAZYVIEW_TEST_PG_TLS_DSN").unwrap_or_default();
    let ca = std::env::var("LAZYVIEW_TEST_PG_TLS_CA").unwrap_or_default();
    let required = [
        "LAZYVIEW_TEST_REQUIRE_PG",
        "LAZYVIEW_TEST_REQUIRE_PG_TLS",
        "LAZYVIEW_TEST_REQUIRE_PG_TLS_HARNESS",
    ]
    .iter()
    .any(|k| std::env::var(k).is_ok_and(|v| v.trim() == "1"));
    if dsn.trim().is_empty() || ca.trim().is_empty() {
        if required {
            panic!(
                "{test}: a require switch is set but LAZYVIEW_TEST_PG_TLS_DSN / \
                 LAZYVIEW_TEST_PG_TLS_CA are not: the TLS leg has to run"
            );
        }
        common::skip_scenario(
            test,
            "no TLS-enabled PostgreSQL target: LAZYVIEW_TEST_PG_TLS_DSN and LAZYVIEW_TEST_PG_TLS_CA \
             name the server and the CA that signed its certificate (scripts/pg-tls-cert.sh, pg17-tls)",
        );
        return None;
    }
    if !std::path::Path::new(&ca).is_file() {
        panic!("{test}: LAZYVIEW_TEST_PG_TLS_CA names no file: `{ca}`");
    }
    Some((dsn.trim().to_string(), ca.trim().to_string()))
}

/// The MySQL-family server of the TLS leg. Same shape as the PostgreSQL one, and the same rule: a
/// require switch makes a missing server a failure.
fn mysql_tls_server_or_skip(test: &str) -> Option<String> {
    let dsn = std::env::var("LAZYVIEW_TEST_MYSQL_TLS_DSN").unwrap_or_default();
    let required = [
        "LAZYVIEW_TEST_REQUIRE_PG_TLS",
        "LAZYVIEW_TEST_REQUIRE_PG_TLS_HARNESS",
    ]
    .iter()
    .any(|k| std::env::var(k).is_ok_and(|v| v.trim() == "1"));
    if dsn.trim().is_empty() {
        if required {
            panic!(
                "{test}: a require switch is set but LAZYVIEW_TEST_MYSQL_TLS_DSN is not: the \
                 MySQL-family half of the TLS leg has to run"
            );
        }
        common::skip_scenario(
            test,
            "no TLS-requiring MySQL-family server: LAZYVIEW_TEST_MYSQL_TLS_DSN names one whose \
             `require_secure_transport` is ON, as every database of the AWS run is configured",
        );
        return None;
    }
    Some(dsn.trim().to_string())
}

/// The `%XX` form `src/config.rs`'s `encode` writes and the product's DSN parser reads back, so the
/// CA path can contain anything the CI workspace contains.
fn encode(s: &str) -> String {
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

/// The same endpoint under a host the certificate does not name (the leaf names `localhost` only).
fn wrong_host(dsn: &str) -> String {
    let (scheme, rest) = dsn.split_once("://").expect("a postgres:// DSN");
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(auth_end);
    let host_start = authority.rfind('@').map(|i| i + 1).unwrap_or(0);
    format!(
        "{scheme}://{}127.0.0.1{}{tail}",
        &authority[..host_start],
        authority[host_start..]
            .find(':')
            .map_or(String::new(), |i| authority[host_start + i..].to_string()),
    )
}

/// The same DSN with every TLS request removed, so the server answers on its own terms. Every
/// TLS-shaped parameter goes, not just the switch: leaving `verify_ca=false` behind would leave a
/// weakened intent in a leg that is supposed to state none.
fn without_tls_request(dsn: &str) -> String {
    let (before_q, query) = match dsn.find('?') {
        Some(i) => (&dsn[..i], &dsn[i + 1..]),
        None => (dsn, ""),
    };
    let kept: Vec<&str> = query
        .split('&')
        .filter(|p| {
            !p.is_empty()
                && ![
                    "require_ssl",
                    "prefer_ssl",
                    "ssl-mode",
                    "verify_ca",
                    "verify_identity",
                    "built_in_roots",
                ]
                .iter()
                .any(|key| p.starts_with(&format!("{key}=")) || *p == *key)
        })
        .collect();
    if kept.is_empty() {
        before_q.to_string()
    } else {
        format!("{before_q}?{}", kept.join("&"))
    }
}

/// What this MySQL-family server says about itself: is TLS mandatory for a session? Read as text
/// and judged, because a system variable arrives as a string (`"1"`) over the text protocol.
async fn server_requires_tls(conn: &mut mysql_async::Conn) -> Option<bool> {
    let rows: Vec<mysql_async::Row> = conn.query("SELECT @@require_secure_transport").await.ok()?;
    let value = rows.first()?.get::<String, usize>(0)?;
    Some(value == "1" || value.eq_ignore_ascii_case("on"))
}

/// What the server says about the TLS state of this session.
async fn pg_ssl_state(client: &tokio_postgres::Client) -> Result<(bool, String)> {
    let row = client
        .query_one(
            "select ssl, coalesce(version, '') from pg_stat_ssl where pid = pg_backend_pid()",
            &[],
        )
        .await?;
    Ok((row.get::<_, bool>(0), row.get::<_, String>(1)))
}

#[tokio::test]
async fn harness_pg_tls_connect_negotiates_tls_on_the_server() {
    let Some((base, ca)) =
        tls_server_or_skip("harness_pg_tls_connect_negotiates_tls_on_the_server")
    else {
        return;
    };
    let dsn = format!("{base}?sslmode=verify-full&sslrootcert={}", encode(&ca));
    let client = pg::connect(&dsn).await.expect(
        "a target DSN that asks for TLS must connect when the CA is trusted and the name matches",
    );
    let (ssl, version) = pg_ssl_state(&client)
        .await
        .expect("reading pg_stat_ssl for this session");
    assert!(
        ssl,
        "the server itself must report this session as TLS (pg_stat_ssl.ssl)"
    );
    // `pg_stat_ssl.version` spells the protocol the server's OpenSSL does (`TLSv1.3`), which is not
    // how rustls names it: match the number, not the dialect.
    let digits: String = version.chars().filter(|c| c.is_ascii_digit()).collect();
    assert!(
        version.to_ascii_lowercase().starts_with("tls")
            && (digits.starts_with("13") || digits.starts_with("12")),
        "a negotiated TLS 1.2 or 1.3 session, got {version:?}"
    );
}

#[tokio::test]
async fn harness_pg_tls_connect_refuses_a_host_the_certificate_does_not_name() {
    let Some((base, ca)) =
        tls_server_or_skip("harness_pg_tls_connect_refuses_a_host_the_certificate_does_not_name")
    else {
        return;
    };
    let dsn = format!(
        "{}?sslmode=verify-full&sslrootcert={}",
        wrong_host(&base),
        encode(&ca)
    );
    let err = match pg::connect(&dsn).await {
        Ok(_) => panic!(
            "verify-full must refuse a host the certificate does not name; \
             a client that verified nothing would connect here too"
        ),
        Err(e) => e,
    };
    let chain = format!("{err:#}").to_ascii_lowercase();
    assert!(
        chain.contains("invalid peer certificate")
            || chain.contains("certnotvalidforname")
            || chain.contains("not valid for")
            || chain.contains("certificate"),
        "expected a certificate / host-name refusal, got: {chain}"
    );
}

#[tokio::test]
async fn harness_pg_tls_connect_refuses_verify_ca_like_the_engine_does() {
    let Some((base, ca)) =
        tls_server_or_skip("harness_pg_tls_connect_refuses_verify_ca_like_the_engine_does")
    else {
        return;
    };
    // The engine has no path that skips the host-name check (`TlsPolicy`), so the harness must not
    // gain one either: the refusal is the proof that both read the DSN with the same parser.
    let dsn = format!("{base}?sslmode=verify-ca&sslrootcert={}", encode(&ca));
    let err = match pg::connect(&dsn).await {
        Ok(_) => panic!("sslmode=verify-ca must be refused, not silently upgraded to verify-full"),
        Err(e) => e,
    };
    assert!(
        format!("{err:#}").contains("host-name check"),
        "expected the engine's refusal of verify-ca, got: {err:#}"
    );
}

#[tokio::test]
async fn harness_pg_tls_connect_leaves_a_dsn_without_sslmode_in_plaintext() {
    let Some((base, _)) =
        tls_server_or_skip("harness_pg_tls_connect_leaves_a_dsn_without_sslmode_in_plaintext")
    else {
        return;
    };
    // The server answers both ways (`ssl = on`, not `hostssl`), so this is the case every other
    // PostgreSQL leg in CI is in: no `sslmode` in the DSN, and the driver's own plaintext session.
    // If this ever reports TLS, the change is no longer additive and the local legs moved without
    // anyone deciding it.
    let client = pg::connect(&base)
        .await
        .expect("a DSN with no sslmode still reaches a server that accepts plaintext");
    let (ssl, _) = pg_ssl_state(&client)
        .await
        .expect("reading pg_stat_ssl for this session");
    assert!(
        !ssl,
        "a DSN that does not ask for TLS must not start using it (pg_stat_ssl.ssl)"
    );
}

#[tokio::test]
async fn harness_mysql_tls_dsn_negotiates_tls_on_the_server() {
    let Some(dsn) = mysql_tls_server_or_skip("harness_mysql_tls_dsn_negotiates_tls_on_the_server")
    else {
        return;
    };
    let mut conn = common::connect(&dsn)
        .await
        .expect("a MySQL-family DSN that asks for TLS must connect to a server that requires it");
    // The server's own answer about this session. `performance_schema.session_status` would be the
    // catalog-shaped way to ask, but this server runs with `performance-schema=OFF`, and the point
    // is what the server negotiated with *this* connection, which `SHOW SESSION STATUS` answers.
    let rows: Vec<mysql_async::Row> = conn
        .query("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
        .await
        .expect("asking the server about this session's cipher");
    let cipher: String = rows
        .first()
        .and_then(|row| row.get::<String, usize>(1))
        .unwrap_or_default();
    assert!(
        !cipher.trim().is_empty(),
        "the server must report a cipher for a session the DSN asked to secure, got {cipher:?}"
    );
    drop(conn);
}

#[tokio::test]
async fn harness_mysql_plain_dsn_is_refused_by_a_server_that_requires_tls() {
    let Some(dsn) = mysql_tls_server_or_skip(
        "harness_mysql_plain_dsn_is_refused_by_a_server_that_requires_tls",
    ) else {
        return;
    };
    // The control for the leg above: without it, a cipher could mean the driver's default rather
    // than the DSN's request. Skipped, not failed, when the server does not require TLS at all:
    // then there is nothing to be refused, and the leg says so out loud. The question is asked over
    // the secured session, because a server that requires TLS will not answer it over a plain one.
    let mut secured = match common::connect_once(&dsn).await {
        Ok(conn) => conn,
        Err(e) => {
            common::skip_scenario(
                "harness_mysql_plain_dsn_is_refused_by_a_server_that_requires_tls",
                &format!("cannot even reach the MySQL-family server over TLS to ask it what it requires: {e:#}"),
            );
            return;
        }
    };
    let requires = server_requires_tls(&mut secured).await;
    drop(secured);
    if requires != Some(true) {
        common::skip_scenario(
            "harness_mysql_plain_dsn_is_refused_by_a_server_that_requires_tls",
            "the MySQL-family server does not require TLS (`require_secure_transport` is OFF), so a \
             plain client is not evidence about anything",
        );
        return;
    }
    let plain = without_tls_request(&dsn);
    match common::connect_once(&plain).await {
        Ok(_) => panic!(
            "a server with `require_secure_transport=ON` must refuse a DSN that does not ask for TLS; \
             if the driver negotiates TLS by itself, say so in this file's docs and in the AWS run \
             contract instead of leaving the parameter's effect unmeasured"
        ),
        Err(e) => {
            let chain = format!("{e:#}").to_ascii_lowercase();
            assert!(
                chain.contains("secure transport")
                    || chain.contains("tls")
                    || chain.contains("ssl")
                    || chain.contains("handshake"),
                "expected a refusal about transport security, got: {chain}"
            );
        }
    }
}
