#!/usr/bin/env bash
# ci-run-block: integration-pgsrc failover engine branch stop (pg17 + pg18 + pg19, blocking)
# FAILOVER ENGINE BRANCH STOP
#
# (S2) The ENGINE's half of the resume gate across a real promotion (tests/pgsrc_failover_engine.rs's
# `pgsrc_failover_engine_a_branch_stop_survives_a_restart`). 23d-failover-resume-gate proves that the
# reader stops a position past a promoted node's branch point. This row proves that the stop holds:
# an engine with no views streams the old primary through an in-process relay (the stand-in for a
# VIP or DNS name), reads a change written on the old primary after the promote, and is switched to
# the promoted node. Its reconnect is refused on the branch, and the run saves where it is before it
# ends, so a restart on the same name is refused on the same position instead of resuming from an
# older save that lies before the branch point. The persist interval is an hour, so the only saves
# are the start's and the stop's; the slot on the promoted node is left untouched by both stops.
#
# The pair is reset first for the reason 23 and 23d give (a node promotes once), and lazyview's own
# tables live on the job's mysql84 service, as in 26-engine-stream.
#
# REQUIRE_PG_HA=1 + STRICT=pgsrc_ + SKIP_REFUSE + the by-name grep: a SKIP of this test is red here.
#
# One row of the PostgreSQL-as-source matrix. The file is sourced by scripts/ci-pgsrc-legs.sh and
# read by scripts/ci-cells.sh and scripts/named-flakes-check.sh; its fields follow that header.
PGSRC_LEG=failover-engine-branch-stop
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_failover_engine -- --color never --test-threads=1 --exact pgsrc_failover_engine_a_branch_stop_survives_a_restart "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_failover_engine pgsrc_failover_engine_a_branch_stop_survives_a_restart pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_failover_engine.rs tests/common/pg_ha.rs scripts/pg-ha-pair.sh)
PGSRC_PATH_UNITS="base lts pgsrc"
pgsrc_leg_env() { # the trio this row promotes, reset; MySQL holds lazyview's tables
  local major=$1 out line port
  out=$(scripts/pg-ha-pair.sh reset "$major" 2>&1) || {
    printf '%s\n' "$out"
    echo "::error::$PGSRC_LEG: the $major HA pair did not come up (the stage that failed is named above)"
    exit 1
  }
  printf '%s\n' "$out"
  while IFS= read -r line; do
    case $line in LAZYVIEW_TEST_PG_HA_*=*) export "${line?}" ;; esac
  done <<<"$out"
  # A pair this row started and still cannot address is a red leg, never a printed SKIP.
  export LAZYVIEW_TEST_REQUIRE_PG_HA=1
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
