#!/usr/bin/env bash
# ci-run-block: integration-pgsrc failover standby admit (pg17 + pg18 + pg19, blocking)
# FAILOVER STANDBY ADMIT
#
# (S1) The reader's admission on a node in recovery and on a copy the standby never persisted
# (tests/pgsrc_failover.rs's `pgsrc_failover_a_standby_is_waited_for_and_an_unpersisted_copy_stops`):
#
#   - on the standby before any promote, a saved cursor whose slot copy is synced and persistent, and
#     a first stream that may create a slot, both answer the reader's in-recovery wait (a named,
#     retried error, not a gate's stop), and neither creates or changes a slot row on either node;
#   - after the promote, a failover slot that was never consumed is judged from its actual row:
#     an absent or temporary copy stops with the slot gate's line, while a persistent synced copy
#     is admitted at the saved position; the row is left as it was. Slot sync is asynchronous, so
#     "never consumed" does not imply "not yet persisted".
#
# A ROW OF ITS OWN: the test promotes, and a promoted node cannot be promoted again, so it needs its
# own reset (see 23d-failover-resume-gate.sh).
#
# REQUIRE_PG_HA=1 + STRICT=pgsrc_ + the by-name grep: a SKIP of this test is red here.
#
# Field format: the header of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=failover-standby-admit
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_failover -- --color never --exact pgsrc_failover_a_standby_is_waited_for_and_an_unpersisted_copy_stops "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_failover pgsrc_failover_a_standby_is_waited_for_and_an_unpersisted_copy_stops pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_failover.rs tests/common/pg_ha.rs scripts/pg-ha-pair.sh src/pgsrc/slot.rs src/pgsrc/stream.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
pgsrc_leg_env() { # a fresh trio: the node this row promotes cannot be promoted again
  local major=$1 out line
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
}
