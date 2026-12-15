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
    // The keyword/value form: the two parameters are cut out of the string by their byte ranges,
    // never re-tokenised and re-joined (#671). [`keyword_params`] reads the parameters under
    // libpq's own rules, so a quoted value holding runs of spaces, tabs or escaped quotes is ONE
    // parameter whose bytes are copied out of the DSN unchanged — the `split_whitespace()` +
    // `join(" ")` this replaces turned `password='a  b'` into `password='a b'`, a different
    // password. Only a removed parameter's own bytes and the one whitespace run that separated it
    // from its neighbour ever go: no byte is added, and two kept parameters never end up with two
    // separators between them.
    let params = keyword_params(dsn);
    let (mut mode, mut root) = (None, None);
    let mut cuts = Vec::new();
    for (idx, param) in params.iter().enumerate() {
        match take_key_value(&param.key, &param.value) {
            Param::Other => continue,
            Param::Mode(v) => mode = Some(v),
            Param::Root(v) => root = Some(v),
        }
        // The parameter takes with it the whitespace that separated it from the DSN: the run in
        // front of it, or, when it is the first, the run behind it — so what is left never starts
        // with a separator that two kept parameters would then share.
        cuts.push(match idx {
            0 => (0, params.get(1).map_or(param.end, |next| next.start)),
            _ => (params[idx - 1].end, param.end),
        });
    }
    if mode.is_none() && root.is_none() {
        return (dsn.to_string(), None, None);
    }
    // The cuts come in the order of the parameters they belong to, so one pass copies what is
    // between them; two TLS parameters written side by side produce cuts that overlap and merge.
    let mut kept = String::with_capacity(dsn.len());
    let mut copied = 0;
    for (from, to) in cuts {
        let from = from.max(copied);
        if from > copied {
            kept.push_str(&dsn[copied..from]);
        }
        copied = to.max(copied);
    }
    kept.push_str(&dsn[copied..]);
    (kept, mode, root)
}

/// One `key=value` parameter of a keyword/value DSN, as a byte range into the original string.
struct KwParam {
    /// Byte offset of the key's first character.
    start: usize,
    /// Byte offset just past the value — past its closing quote when it has one. Together with
    /// [`KwParam::start`] this is the parameter's own bytes, so it is cut out by range alone.
    end: usize,
    /// The key exactly as written — libpq's parameter names are matched case-insensitively.
    key: String,
    /// The value with its surrounding quotes removed and its `\<char>` escapes resolved, which is
    /// the value `tokio_postgres::Config` reads for it.
    value: String,
}

/// Reads the parameters of a keyword/value (libpq "block") DSN the way libpq itself does
/// (`parse_connection_string` in `fe-connect.c`): parameters are separated by whitespace; the key
/// is `[A-Za-z0-9_]+`, optionally followed by whitespace and then `=` (whitespace after the `=` is
/// skipped as well); a value that begins with `'` runs to the next unescaped `'` and only
/// whitespace or the end of the string may follow the closing quote; an unquoted value runs to the
/// next whitespace. In both kinds of value `\<char>` stands for `<char>` itself — that is libpq's
/// rule inside quotes and `tokio_postgres`'s rule in both kinds, and it is what makes an escaped
/// space value text rather than a separator.
///
/// Whatever the rules above do not accept (a token with no key or no `=`, a value with no closing
/// quote, characters after a closing quote) is not a parameter: reading stops there and the rest of
/// the string is left for the caller to hand on verbatim — libpq rejects such a DSN outright, so
/// the only sensible thing here is not to touch it. Stopping is also what keeps an `sslmode=` that
/// sits INSIDE a quoted value safe from removal: inside the quotes it is value text, never a
/// parameter.
///
/// A doubled quote is one of those rejections, not an escape: `''` ends the value at its first
/// `'` and leaves the second one as a character after the closing quote. That is what libpq does
/// (doubling is SQL's rule, not libpq's — an apostrophe in a value is `\'`), and it is what
/// `tokio_postgres::Config::from_str` does with the same string: it rejects it. So this split and
/// the driver agree; the `agrees_with_the_driver_about_quotes` test pins both halves of that,
/// together with a quoted empty value, which both accept.
fn keyword_params(dsn: &str) -> Vec<KwParam> {
    let bytes = dsn.as_bytes();
    let mut params = Vec::new();
    let mut i = 0;
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i == bytes.len() {
            return params;
        }
        let start = i;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        if i == start {
            return params; // no key where one is required: the rest is not parameters
        }
        let key_end = i;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1; // libpq allows whitespace between the key and its `=` too
        }
        if i == bytes.len() || bytes[i] != b'=' {
            return params; // libpq: `missing "=" after "<key>"`
        }
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1; // ... and between the `=` and the value
        }
        let quoted = i < bytes.len() && bytes[i] == b'\'';
        if quoted {
            i += 1;
        }
        let mut value = String::new();
        let mut plain = i; // the part of the value still to be copied verbatim, up to an escape
        loop {
            if i == bytes.len() {
                if quoted {
                    return params; // libpq: no closing quote
                }
                value.push_str(&dsn[plain..i]);
                break;
            }
            if bytes[i] == b'\\' {
                value.push_str(&dsn[plain..i]);
                match dsn[i + 1..].chars().next() {
                    Some(escaped) => {
                        value.push(escaped);
                        i += 1 + escaped.len_utf8();
                    }
                    // a `\` at the very end ends the value, which is what `tokio_postgres` reads
                    None => i = bytes.len(),
                }
                plain = i;
                continue;
            }
            if bytes[i] == b'\'' && quoted {
                value.push_str(&dsn[plain..i]);
                i += 1; // past the closing quote
                break;
            }
            if !quoted && bytes[i].is_ascii_whitespace() {
                value.push_str(&dsn[plain..i]);
                break;
            }
            i += 1;
        }
        if quoted && i < bytes.len() && !bytes[i].is_ascii_whitespace() {
            return params; // libpq: `extra characters after closing quote`
        }
        params.push(KwParam {
            start,
            end: i,
            key: dsn[start..key_end].to_string(),
            value,
        });
    }
}

/// What one DSN parameter turned out to be.
enum Param {
    Mode(String),
    Root(String),
    Other,
}

/// One `key=value` piece of a DSN's URL query block.
fn take_param(p: &str) -> Param {
    let Some((k, v)) = p.split_once('=') else {
        return Param::Other;
    };
    take_key_value(k, v)
}

/// Classifies one DSN parameter by its key: the two this split owns, matched case-insensitively
/// (libpq's rule for parameter names), and everything else. Both values are percent-decoded for
/// the caller that reads them itself, the way [`crate::config`] encodes them.
fn take_key_value(key: &str, value: &str) -> Param {
    if key.eq_ignore_ascii_case("sslmode") {
        Param::Mode(crate::secrets::percent_decode(value))
    } else if key.eq_ignore_ascii_case("sslrootcert") {
        Param::Root(crate::secrets::percent_decode(value))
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

    /// pg-parity row 10 (T3): the tree carries exactly ONE rustls crypto provider — the pin of
    /// the 2026-12-02 ruling, which exists because a second one broke MySQL-family TLS in CI run
    /// 46887816894 (#482): rustls 0.23's default feature set is `aws_lc_rs`, `mysql_async` picks
    /// the provider through `CryptoProvider::get_default()`, and rustls refuses to choose between
    /// two. The feature-resolved proof is `cargo tree -e normal` (CI's `nodefault` job runs that
    /// grep as its own step); this pins the SOURCE shape that keeps it aws-lc-free — the exact
    /// lines Cargo.toml's own comments name as the one place the request originates (the
    /// `pgwire-replication` line): every rustls consumer asks `default-features = false`, the
    /// provider crates name `ring` explicitly, and `pgwire-replication` is never taken with its
    /// `tls-rustls` feature (whose `tokio-rustls` defaults are what pulled `aws_lc_rs` in). A
    /// test and not a comment because a dependency bump that flips one of these lines is exactly
    /// how this regressed the first time.
    #[test]
    fn the_dependency_shape_keeps_exactly_one_rustls_provider() {
        let path = format!("{}/Cargo.toml", env!("CARGO_MANIFEST_DIR"));
        let toml =
            std::fs::read_to_string(&path).expect("the package manifest sits at the crate root");
        let code = |l: &str| !l.trim_start().starts_with('#');
        for line in toml.lines().filter(|l| code(l)) {
            let low = line.to_ascii_lowercase();
            assert!(
                !(low.contains("aws-lc-rs") || low.contains("aws_lc_rs")),
                "{path}: a dependency line names the aws-lc provider, which would put a second \
                 rustls CryptoProvider in the tree: {line}"
            );
        }
        let dep = |name: &str| {
            toml.lines()
                .filter(|l| code(l))
                .find(|l| l.trim_start().starts_with(&format!("{name} =")))
                .unwrap_or_else(|| panic!("{path}: the {name} dependency line is gone"))
                .to_string()
        };
        for name in [
            "mysql_async",
            "tokio-postgres-rustls",
            "rustls",
            "tokio-rustls",
            "pgwire-replication",
        ] {
            let line = dep(name);
            assert!(
                line.contains("default-features = false"),
                "{path}: {name} must stay `default-features = false` — a defaulted rustls \
                 consumer re-enables the aws-lc-rs feature: {line}"
            );
        }
        for name in [
            "mysql_async",
            "tokio-postgres-rustls",
            "rustls",
            "tokio-rustls",
        ] {
            let line = dep(name);
            assert!(
                line.contains("\"ring\""),
                "{path}: {name} must name the ring provider explicitly (this module's \
                 `client_config` and `mysql_async`'s handshake both depend on there being \
                 exactly one): {line}"
            );
        }
        let pgwire = dep("pgwire-replication");
        assert!(
            !pgwire.contains("tls-rustls"),
            "{path}: pgwire-replication must never be taken with `tls-rustls` — that feature's \
             `tokio-rustls` defaults are the one source of the aws_lc_rs request (the Cargo.toml \
             comment on that line tells the whole story): {pgwire}"
        );
    }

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

    /// The keyword/value form is cut out by byte ranges, so everything that is not one of the two
    /// removed parameters stays exactly as it was written (#671). The `split_whitespace()` +
    /// `join(" ")` this replaces squashed `password='a  b'` into `password='a b'`, which is a
    /// different password — and it did so silently, on the way to `tokio_postgres::Config`.
    #[test]
    fn split_tls_params_keyword_form_removes_only_the_two_parameters() {
        // (dsn, the same DSN with nothing but the TLS parameters taken out, sslmode, sslrootcert)
        let cases: &[(&str, &str, Option<&str>, Option<&str>)] = &[
            // Runs of spaces and a tab inside one quoted value, `sslmode` in the middle.
            (
                "host=db.internal port=5432 user=lv password='a  b\tc' sslmode=require dbname=lvtest",
                "host=db.internal port=5432 user=lv password='a  b\tc' dbname=lvtest",
                Some("require"),
                None,
            ),
            // The TLS parameter first: the separator behind it goes with it, so what is left does
            // not start with whitespace.
            (
                "sslmode=verify-full host=db.internal password='a  b'",
                "host=db.internal password='a  b'",
                Some("verify-full"),
                None,
            ),
            // Both parameters last, written side by side: they merge into one cut, so the kept DSN
            // ends at its last value with no leftover separator.
            (
                "user=lv dbname=lvtest sslmode=require sslrootcert=%2Ftmp%2Fca.pem",
                "user=lv dbname=lvtest",
                Some("require"),
                Some("/tmp/ca.pem"),
            ),
            // An `sslmode=` INSIDE a quoted password is value text, never a parameter, and the CA
            // path is a quoted value of its own (with a space in it).
            (
                "user=lv password='sslmode=require  x' sslmode=disable sslrootcert='/tmp/c a.pem'",
                "user=lv password='sslmode=require  x'",
                Some("disable"),
                Some("/tmp/c a.pem"),
            ),
            // Escaped quote and escaped backslash keep their backslashes: the bytes are copied, not
            // re-rendered. (Also checks a key matched case-insensitively.)
            (
                r"user=lv password='it\'s  a\\test' SSLMODE=require",
                r"user=lv password='it\'s  a\\test'",
                Some("require"),
                None,
            ),
            // A repeated key: both copies go, the last value is the one reported (libpq's rule).
            (
                "host=h sslmode=require password='a  b' sslmode=verify-full",
                "host=h password='a  b'",
                Some("verify-full"),
                None,
            ),
            // Whitespace before the closing quote of a quoted value is part of the value.
            (
                "application_name='lv  src ' sslrootcert='/tmp/ca.pem'",
                "application_name='lv  src '",
                None,
                Some("/tmp/ca.pem"),
            ),
            // Whitespace around the `=` is separator, not value (libpq skips both sides).
            (
                "host=h sslmode = require password='a  b'",
                "host=h password='a  b'",
                Some("require"),
                None,
            ),
            // Non-ASCII, escaped and unescaped. The escaped character is consumed by its WHOLE
            // UTF-8 length (`i += 1 + escaped.len_utf8()`): with a plain `i += 2` the next copy
            // would start inside `é` and panic on a char boundary instead of cutting wrong bytes.
            (
                r"user=lv password='päss  wörd\é  x' sslmode=require dbname=lv",
                r"user=lv password='päss  wörd\é  x' dbname=lv",
                Some("require"),
                None,
            ),
            (
                "host=h sslrootcert='/tmp/äöü  ca.pem' dbname=lv",
                "host=h dbname=lv",
                None,
                Some("/tmp/äöü  ca.pem"),
            ),
            // An escaped space continues an UNQUOTED value — the driver reads `pä sword` for it,
            // so it is one parameter and its range is cut whole.
            (
                r"user=lv sslmode=require password=pä\ ssword dbname=lv",
                r"user=lv password=pä\ ssword dbname=lv",
                Some("require"),
                None,
            ),
        ];
        for (dsn, want, want_mode, want_root) in cases {
            let (got, mode, root) = split_tls_params(dsn);
            assert_eq!(got, *want, "only the TLS parameters may go, from `{dsn}`");
            assert_eq!(mode.as_deref(), *want_mode, "sslmode of `{dsn}`");
            assert_eq!(root.as_deref(), *want_root, "sslrootcert of `{dsn}`");
            // No byte added, none moved: what is left is the input with bytes deleted only.
            let mut rest = dsn.chars();
            assert!(
                got.chars().all(|c| rest.any(|x| x == c)),
                "`{got}` is not `{dsn}` with bytes deleted"
            );
            // The whole point of the split: the driver still parses what is left.
            tokio_postgres::Config::from_str(&got)
                .unwrap_or_else(|e| panic!("`{got}` no longer parses: {e}"));
        }
    }

    /// #671 in one sentence: the password a quoted value holds must still be that password after
    /// the split. Byte-exactness of what is kept is what proves it — a re-joined DSN passed every
    /// other assertion here and still changed the password.
    #[test]
    fn split_tls_params_keyword_form_keeps_the_password_the_driver_reads() {
        let (dsn, mode, root) =
            split_tls_params(r"user=lv sslmode=require password='it\'s  a\\test' dbname=lvtest");
        assert_eq!(mode.as_deref(), Some("require"));
        assert!(root.is_none());
        assert_eq!(
            dsn, r"user=lv password='it\'s  a\\test' dbname=lvtest",
            "the quoted password is copied byte for byte, backslashes included"
        );
        let config = tokio_postgres::Config::from_str(&dsn).expect("the rest still parses");
        assert_eq!(
            config.get_password(),
            Some(r"it's  a\test".as_bytes()),
            "the driver still reads the password that was written"
        );
    }

    /// A keyword DSN the libpq rules do not accept is left alone rather than guessed at: libpq
    /// rejects it, so the one thing the split must not do is hand the driver a *different* string
    /// than the one the operator wrote — and an unterminated quote means every `sslmode=` after it
    /// could be value text.
    #[test]
    fn split_tls_params_keyword_form_leaves_what_libpq_rejects_alone() {
        for dsn in [
            // no closing quote: everything after the opening one is value text, `sslmode` included
            "host=h password='a  b sslmode=require",
            // characters after a closing quote
            "host=h password='a  b'x sslmode=require",
            // no `=` at all
            "host=h sslmode require",
            // a value that never arrives after the `=`
            "host=h password='a  b' sslmode",
        ] {
            let (got, mode, root) = split_tls_params(dsn);
            assert_eq!(
                got, dsn,
                "a DSN libpq rejects is handed on untouched: `{dsn}`"
            );
            assert!(
                mode.is_none() && root.is_none(),
                "nothing is read out of `{dsn}`"
            );
            // And the driver refuses it too: leaving such a DSN alone is agreement with the one
            // reader that has to accept it, not a silent gap in this one.
            assert!(
                tokio_postgres::Config::from_str(dsn).is_err(),
                "`{dsn}` is refused by `tokio_postgres::Config::from_str` as well"
            );
        }

        // A keyword DSN without either parameter keeps every separator, however silly: two spaces,
        // a tab and trailing whitespace included.
        let untouched = "host=h  \tuser=lv   password='a  b'   ";
        let (got, mode, root) = split_tls_params(untouched);
        assert_eq!(got, untouched);
        assert!(mode.is_none() && root.is_none());
    }

    /// A doubled quote is **not** an escape — that is SQL's rule, not libpq's. The value ends at
    /// the first `'`, the second one is then a character after the closing quote, and the scanner
    /// stops there; libpq calls it `extra characters after closing quote` and
    /// `tokio_postgres::Config::from_str` rejects the same string, so handing it on untouched is
    /// agreement with the reader, not a limitation to name. The contrast case is a quoted EMPTY
    /// value, which both accept: it survives the split byte for byte.
    #[test]
    fn split_tls_params_keyword_form_agrees_with_the_driver_about_quotes() {
        let rejected = "user=lv password='a''b' sslmode=require";
        let (got, mode, root) = split_tls_params(rejected);
        assert_eq!(
            got, rejected,
            "the first quote ends the value, so nothing here is guessed at"
        );
        assert!(mode.is_none() && root.is_none());
        assert!(
            tokio_postgres::Config::from_str(rejected).is_err(),
            "the driver refuses the same DSN the split refused to read"
        );

        let (dsn, mode, root) = split_tls_params("user=lv password='' sslmode=require");
        assert_eq!(
            dsn, "user=lv password=''",
            "an empty quoted value is a value"
        );
        assert_eq!(mode.as_deref(), Some("require"));
        assert!(root.is_none());
        let config = tokio_postgres::Config::from_str(&dsn).expect("an empty value still parses");
        assert_eq!(
            config.get_password(),
            Some(b"".as_slice()),
            "and the driver still reads it as empty"
        );
    }
}
