#!/usr/bin/env bash
# ci-run-block: integration-pgsrc engine repair (pg17 + pg18 + pg19, blocking)
# ENGINE REPAIR
#
# (E3c) The engine-level proof in tests/pgsrc_engine_repair.rs. The PostgreSQL flush fence answers
# the paths outside the stream flush: the final flush of a clean stop applies what the stream
# delivered, and the catalog re-check swaps a view in place after a column is added. A slot dropped
# under a running engine stops it with the operator's line and marks the views stale, a plain start
# then stops the same way and makes no slot, and the operator's one rebuild converges; a slot found
# ahead of the saved cursor stops the start and leaves the views' state rows alone, and a rebuild with
# that slot there builds at a snapshot of its own; a view defined while the engine is down is built at
# the next start at a snapshot of its own while the others resume; a target that comes back closes its
# own read's window only under the flush fence. Each leg drops or makes only its own instance's slot. The runner supplies
# each PostgreSQL DSN and REQUIRE_PG=1; this hook supplies the MySQL 8.4 metadata server from the
# same compose file. PGSRC_SKIP_REFUSE=1 makes a skip red.
#
# One row of the PostgreSQL-as-source matrix. The file is sourced by scripts/ci-pgsrc-legs.sh and
# read by scripts/ci-cells.sh and scripts/named-flakes-check.sh; its fields follow that header.
PGSRC_LEG=engine-repair
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_engine_repair -- --color never --test-threads=1 --exact pgsrc_engine_repair_stop_applies_what_was_delivered pgsrc_engine_repair_ddl_swaps_in_place pgsrc_engine_repair_lost_slot_stops_without_rebuild pgsrc_engine_repair_slot_ahead_keeps_views pgsrc_engine_repair_later_build_converges pgsrc_engine_repair_own_read_ends_under_the_fence "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_engine_repair pgsrc_engine_repair_ pgsrc"
)
PGSRC_PATH_UNITS="base lts pgsrc"
PGSRC_PATHS=(tests/pgsrc_engine_repair.rs)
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
