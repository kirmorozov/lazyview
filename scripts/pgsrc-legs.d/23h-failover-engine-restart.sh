#!/usr/bin/env bash
# ci-run-block: integration-pgsrc failover engine restart (pg17 + pg18 + pg19, blocking)
# FAILOVER ENGINE RESTART
#
# (S3) An engine stopped cleanly before a real promotion starts again on the promoted node
# (tests/pgsrc_failover_engine.rs's `pgsrc_failover_engine_restarts_across_a_promote`). An engine with
# no views reads a change on the guarded primary and stops; the standby is promoted, its stale
# synchronized_standby_slots entry is cleared, a change is written there, and the relay that stands in
# for the VIP or DNS name is pointed at it. The restart is admitted with the promoted node's timeline,
# streams from the saved position, and reads, saves and acks the change. Its one failover line is the
# ERROR that says the promoted node has no standby to fail over to yet.
#
# A ROW OF ITS OWN: the test promotes, and a promoted node cannot be promoted again, so the pair is
# reset first. lazyview's own tables live on the job's mysql84 service, as in 26-engine-stream.
#
# REQUIRE_PG_HA=1 + STRICT=pgsrc_ + SKIP_REFUSE + the by-name grep: a SKIP of this test is red here.
#
# One row of the PostgreSQL-as-source matrix; field format: the header of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=failover-engine-restart
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_failover_engine -- --color never --test-threads=1 --exact pgsrc_failover_engine_restarts_across_a_promote "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_failover_engine pgsrc_failover_engine_restarts_across_a_promote pgsrc"
)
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
