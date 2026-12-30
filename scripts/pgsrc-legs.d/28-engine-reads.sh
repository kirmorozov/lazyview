#!/usr/bin/env bash
# ci-run-block: integration-pgsrc engine reads (pg17 + pg18 + pg19, blocking)
# ENGINE READS
#
# (E3b) The engine-level proof in tests/pgsrc_engine_reads.rs. A view over a PostgreSQL source behind
# LAZYVIEW_TEST_PG_SOURCE is maintained by the source's own reads once its first build is in: rows
# written behind a held build's snapshot reach it once through the stream and its catch-up; joined,
# outer-joined, composite-NULL, two-hop and generated-column views converge through partner updates
# and key moves; a TRUNCATE is refreshed by a sweep in chunks with the vanished units deleted and no
# whole-view read; a crash and a stop with writes while down lose and duplicate nothing; and every
# type the codec carries is exact as a cell and as a bound unit key. Each flush reads only after the
# server's snapshot shows every delivered transaction (the minimal flush fence). The runner supplies
# each PostgreSQL DSN and REQUIRE_PG=1; this hook supplies the MySQL 8.4 metadata server from the
# same compose file. PGSRC_SKIP_REFUSE=1 makes a skip red.
#
# One row of the PostgreSQL-as-source matrix. The file is sourced by scripts/ci-pgsrc-legs.sh and
# read by scripts/ci-cells.sh and scripts/named-flakes-check.sh; its fields follow that header.
PGSRC_LEG=engine-reads
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_engine_reads -- --color never --test-threads=1 --exact pgsrc_engine_reads_write_behind_the_snapshot_arrives_once pgsrc_engine_reads_join_derivation_and_hop_converge pgsrc_engine_reads_refresh_sweep_and_catchup_match_oracle pgsrc_engine_reads_restart_preserves_units pgsrc_engine_reads_parameter_and_row_codec "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_engine_reads pgsrc_engine_reads_ pgsrc"
)
PGSRC_PATH_UNITS="base lts pgsrc"
PGSRC_PATHS=(tests/pgsrc_engine_reads.rs)
pgsrc_leg_env() { # MySQL holds lazyview's tables for three legs; PostgreSQL is the source selected above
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
