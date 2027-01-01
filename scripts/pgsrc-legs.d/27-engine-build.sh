#!/usr/bin/env bash
# ci-run-block: integration-pgsrc engine first build (pg17 + pg18 + pg19, blocking)
# ENGINE FIRST BUILD
#
# (E3a) The engine-level proof in tests/pgsrc_engine_build.rs. A PostgreSQL source behind
# LAZYVIEW_TEST_PG_SOURCE is built from ONE exported snapshot: the slot is created with it, every
# view of the start reads at it, the targets hold the source's rows, the saved cursor is the
# snapshot's point, and a restart resumes without a build; the view's half of the connect gate
# refuses one view alone (mixed-case and folded names pass); views that applied changes with no
# saved cursor stop the start; and the same first build runs with a PostgreSQL metadata store.
# The runner supplies each PostgreSQL DSN and REQUIRE_PG=1; this hook supplies the MySQL 8.4
# metadata server from the same compose file. PGSRC_SKIP_REFUSE=1 makes a skip red.
#
# One row of the PostgreSQL-as-source matrix. The file is sourced by scripts/ci-pgsrc-legs.sh and
# read by scripts/ci-cells.sh and scripts/named-flakes-check.sh; its fields follow that header.
PGSRC_LEG=engine-build
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_engine_build -- --color never --test-threads=1 --exact pgsrc_engine_build_first_snapshot_converges pgsrc_engine_build_preflight_is_per_view_and_mixed_case pgsrc_engine_build_missing_saved_cursor_stops pgsrc_engine_build_pg_meta_round_trip "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_engine_build pgsrc_engine_build_ pgsrc"
)
PGSRC_PATH_UNITS="base lts pgsrc"
PGSRC_PATHS=(tests/pgsrc_engine_build.rs)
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
