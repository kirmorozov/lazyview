#!/usr/bin/env bash
# ci-run-block: integration-pgsrc transport over TLS (pg17-tls, blocking)
# TRANSPORT TLS
#
# (6) The TLS half of the transport row, live: the same walsender session over a TLS session the
# DSN asked for, on pg17-tls (the grid's only ssl=on server; see docker-compose.test.yml). The test
# asserts twice, on the SERVER and not on the client's own word: pg_stat_ssl joined to
# pg_stat_activity on this walsender's application_name says ssl = true with a negotiated version
# and cipher (a silent plaintext fallback would stream rows and still be caught), and the SAME
# server, same port, is REFUSED when the DSN names no sslrootcert -- so "TLS is on" and
# "verification is real" are pinned by one green leg, and a refusal that the engine would redial
# forever is pinned too (is_transient must say no). The certificate of the step above (its own
# step in this job, scripts/pg-tls-cert.sh) names only localhost, which is what makes the refused
# half meaningful: the good DSN is localhost and the test swaps the host to 127.0.0.1 to watch
# verify-full refuse it. The CA comes out of the container with `docker compose cp`, so the key
# never leaves it. REQUIRE_PG=1 + STRICT=pgsrc_ + the grep gate: a SKIP of this test is red here
# (the job's skip guard would also catch it).
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=transport-tls-pg17-tls
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_transport -- --color never --exact pgsrc_transport_streams_over_tls_verified "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_transport pgsrc_transport_streams_over_tls_verified pgsrc"
)
pgsrc_leg_env() { # the TLS row carries its own DSN: the ssl=on server, the host-side CA, no PG_DSNS
  export LAZYVIEW_TEST_PG_TLS_DSN="postgres://lv:lv@localhost:$(pgsrc_port pg17-tls)/lvtest"
  export LAZYVIEW_TEST_PG_TLS_CA="$PWD/tmp/ci-pg-tls/ca.crt"
  export LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_REQUIRE_PG_TLS=1
}
