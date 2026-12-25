#!/usr/bin/env bash
# ci-run-block: integration-pgsrc engine stream + MySQL metadata (pg17 + pg18 + pg19, blocking)
# ENGINE STREAM WITH MYSQL METADATA
#
# (E2) The engine-level proof in tests/pgsrc_engine_stream.rs. A PostgreSQL source is streamed
# behind LAZYVIEW_TEST_PG_SOURCE while lazyview's own tables live on a MySQL 8.4 endpoint: the
# first start saves the slot's own point with its cluster identity, INSERT/UPDATE/DELETE are
# applied, the slot is acked only after the save, and a restart resumes from that saved point.
# The runner supplies each PostgreSQL DSN and REQUIRE_PG=1; this hook supplies the second family
# from the same compose file, so the leg cannot silently skip for want of the metadata server.
# PGSRC_SKIP_REFUSE=1 makes the test's explicit no-MySQL SKIP red as well as the job's skip guard.
#
# One row of the PostgreSQL-as-source matrix. The file is sourced by scripts/ci-pgsrc-legs.sh and
# read by scripts/ci-cells.sh and scripts/named-flakes-check.sh; its fields follow that header.
PGSRC_LEG=engine-stream
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_engine_stream -- --color never --test-threads=1 --exact pgsrc_engine_stream_saves_acks_and_resumes "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_engine_stream pgsrc_engine_stream_saves_acks_and_resumes pgsrc"
)
PGSRC_PATH_UNITS="base lts pgsrc"
PGSRC_PATHS=(tests/pgsrc_engine_stream.rs)
pgsrc_leg_env() { # MySQL holds lazyview's tables; PostgreSQL is the source selected above
  local port
  port=$(awk '
    /^  mysql84:[[:space:]]*$/ { in_mysql = 1; next }
    in_mysql && match($0, /127\.0\.0\.1:[0-9]+:3306/) {
      p = substr($0, RSTART, RLENGTH)
      sub(/^127\.0\.0\.1:/, "", p)
      sub(/:3306$/, "", p)
      print p
      exit
    }
  ' docker-compose.test.yml)
  [ -n "$port" ] || {
    echo "::error::$PGSRC_LEG: docker-compose.test.yml publishes no mysql84 port" >&2
    exit 1
  }
  export LAZYVIEW_TEST_DSNS="mysql84=mysql://lv:lv@127.0.0.1:${port}/lvtest"
}
