#!/usr/bin/env bash
# Generates the self-signed certificate the `pg17-tls` service boots with (issue #521: the TLS target
# that proves LAZYVIEW_TLS=verify-full connects over a verified TLS channel to a PostgreSQL server and
# refuses a host name the certificate does not name). One script so the CI cert step and any local
# full-tier run produce the SAME material and cannot drift.
#
# ONE TLS SERVICE, BOTH ROLES (the target floor of 2026-12-06, "we dont need to support <17 target"):
# `pg17-tls` (host port 35443) serves the TARGET legs above AND the SOURCE-side walsender TLS leg of
# issue #57, row S2a-tls (tests/pgsrc_transport.rs::pgsrc_transport_streams_over_tls_verified, CI job
# `integration-pgsrc`). Both need exactly the same material, a CA the client pins with
# LAZYVIEW_TEST_PG_TLS_CA and a leaf naming `localhost`, on a major BOTH floors accept (17+), so there
# is one service and one script rather than a pair that could drift. #521's separate TLS TARGET row
# (`pg16-tls`, port 35442) went with the target floor: a 16 server cannot pass `MIN_TARGET_MAJOR`
# (`src/target/postgres/connect.rs`) any more, so it had no leg left to serve. Each consumer adds the
# TLS service to its job's SERVICES and points one step's LAZYVIEW_TEST_PG_TLS_* at this directory.
#
# What it writes (into tmp/ci-pg-tls, which docker-compose.test.yml mounts read-only at /certs on
# pg17-tls): a throwaway CA (ca.crt / ca.key) and a server certificate signed by it that names ONLY
# `localhost` (server.crt / server.key). The verify-full leg connects as `localhost` (chain and host
# name verified, so it must succeed) and is refused as `127.0.0.1` (no IP SAN, so the host-name check
# must fail) — exactly what the two TLS lib tests in src/target/postgres/connect.rs assert. The client
# trusts the CA through LAZYVIEW_TEST_PG_TLS_CA pointing at ca.crt.
#
# It regenerates the material on every run (fresh certs), which is what the CI `integration-pg` cert
# step has always done; the leaf key is left mode 0600 and owned by the container's postgres uid (999)
# so the server can read it.
#
# Usage:
#   scripts/pg-tls-cert.sh [dir]      # dir defaults to <repo>/tmp/ci-pg-tls, or $PG_TLS_CERT_DIR
#
# In CI the `integration-pg` job calls this before it brings the servers up (pg17-tls reads the certs
# at start, with ssl=on; `integration-pgsrc` has the same step for its walsender leg). Locally the
# sanctioned runner needs no help: `tmp/lvs-suite.sh`'s `pg17-tls` FLAVOR boots the service itself (see
# the SOURCE-side leg at the bottom of this header) and sets the CI step's env, which is what the two
# TARGET lib tests read as well. By hand, outside that runner, bring the one TLS service up the way the
# bottom of this header says (a per-run project plus tmp/lvs-compose-bridge-tls.yml), which is:
#   scripts/pg-tls-cert.sh
#   docker compose -f docker-compose.test.yml -f docker-compose.local.yml \
#     -f tmp/lvs-compose-bridge-tls.yml -p lv-tls-target up -d --wait pg17-tls
# then point the two lib tests at it (the CI step sets these; the cert names only `localhost`):
#   LAZYVIEW_TEST_REQUIRE_PG_TLS=1 \
#   LAZYVIEW_TEST_PG_TLS_DSN=postgres://lv:lv@localhost:35443/lvtest \
#   LAZYVIEW_TEST_PG_TLS_CA=$PWD/tmp/ci-pg-tls/ca.crt \
#   cargo test --lib -- --exact --nocapture \
#     target::postgres::connect::tests::verify_full_connects_to_a_tls_server \
#     target::postgres::connect::tests::verify_full_refuses_a_wrong_host_name
#
# The SOURCE-side leg (`pg17-tls`, port 35443, CI job `integration-pgsrc`) does NOT need any of that
# by hand: `tmp/lvs-suite.sh` has a `pg17-tls` FLAVOR — it issues this material inside the TLS lock,
# boots the service under the suite's bridge rules (owner rule of 2026-11-17: no per-run compose
# network) and takes it down with `down -v` when the run ends, all by itself:
#   tmp/lvs-suite.sh <target>/debug/deps/pgsrc_transport-<hash> <out-dir> pg17-tls \
#     pgsrc_transport_streams_over_tls_verified
# The flavor's env is the CI step's own (LAZYVIEW_TEST_PG_TLS_DSN / _CA, LAZYVIEW_TEST_REQUIRE_PG_TLS=1
# plus the pgsrc switches REQUIRE_PG=1 and STRICT=pgsrc_), so a SKIP of the named test is red there,
# never green. The service is docker-compose.test.yml's own since the S2a-tls PR landed it (and since
# the target floor it is the grid's ONLY TLS service, serving the target's verify-full legs from the
# same certificate), so reproducing the leg by hand is a per-run project plus the one-service overlay
# (tmp/lvs-compose-bridge-tls.yml) and a `down -v` as soon as the proof is done. Run it from the
# checkout that OWNS the compose file:
# docker-compose.test.yml mounts ./tmp/ci-pg-tls, so a run from a worktree must pass the WORKTREE's
# tmp/ci-pg-tls (the default is the checkout the SCRIPT lives in — passing a different directory than
# the mount reads serves a leaf signed by one CA against a client pinning the other, and rustls
# reports exactly that as `invalid peer certificate: BadSignature`):
#   scripts/pg-tls-cert.sh tmp/ci-pg-tls
#   docker compose -f docker-compose.test.yml -f docker-compose.local.yml \
#     -f tmp/lvs-compose-bridge-tls.yml -p pgsrc-tls up -d --wait pg17-tls
#   LAZYVIEW_TEST_REQUIRE_PG_TLS=1 \
#   LAZYVIEW_TEST_PG_TLS_DSN=postgres://lv:lv@localhost:35443/lvtest \
#   LAZYVIEW_TEST_PG_TLS_CA=$PWD/tmp/ci-pg-tls/ca.crt \
#   cargo test --test pgsrc_transport -- --color never --exact --nocapture \
#     pgsrc_transport_streams_over_tls_verified
# (tmp/lvs-compose-bridge-tls.yml is the one-service overlay that run passes: the service itself is
# docker-compose.test.yml's, so the overlay carries only the runner's per-run rule for it.)
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
dir=${1:-${PG_TLS_CERT_DIR:-$REPO/tmp/ci-pg-tls}}

rm -rf "$dir"; mkdir -p "$dir"

# A self-signed CA signs a server certificate naming only `localhost`: the target connects as
# `localhost` (chain + host name verified) and is refused as `127.0.0.1` (no IP SAN).
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$dir/ca.key" -out "$dir/ca.crt" \
  -days 3650 -subj "/CN=lazyview test CA" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
openssl req -newkey rsa:2048 -nodes -keyout "$dir/server.key" -out "$dir/server.csr" \
  -subj "/CN=localhost"
printf 'subjectAltName=DNS:localhost\n' > "$dir/server.ext"
openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
  -CAcreateserial -out "$dir/server.crt" -days 3650 -extfile "$dir/server.ext"

chmod 644 "$dir/ca.crt" "$dir/server.crt"
chmod 600 "$dir/server.key" "$dir/ca.key"

# The server (postgres, uid 999 in the container) must own the leaf key it reads. CI runs the step as
# the unprivileged runner and uses sudo; a local host does the same, or re-runs this script with sudo.
for key in "$dir/server.key" "$dir/ca.key"; do
  if [ "$(id -u)" = 0 ]; then
    chown 999:999 "$key"
  elif command -v sudo >/dev/null 2>&1 && sudo -n chown 999:999 "$key" 2>/dev/null; then
    : # host root available without a prompt (the CI runners) — done
  else
    # Keep the key usable and private; booting pg17-tls needs uid 999 to read it, so say so plainly.
    chmod 600 "$key"
    echo "pg-tls-cert: $key is owned by uid $(id -u); the pg17-tls container's postgres (uid 999) cannot read it." >&2
    echo "pg-tls-cert: re-run this script with sudo, or run 'sudo chown 999:999 $key', before 'docker compose up pg17-tls'." >&2
  fi
done

echo "pg17-tls certificate: $(openssl x509 -in "$dir/server.crt" -noout -subject -ext subjectAltName | tr '\n' ' ')"
