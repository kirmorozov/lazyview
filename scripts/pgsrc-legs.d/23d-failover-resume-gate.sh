#!/usr/bin/env bash
# ci-run-block: integration-pgsrc failover resume gate (pg17 + pg18 + pg19, blocking)
# FAILOVER RESUME GATE
#
# (H3) The resume GUARD across a real promotion (tests/pgsrc_failover.rs's
# `pgsrc_failover_the_resume_gate_judges_both_sides_of_a_real_fork`). The row above (23-failover-promote)
# proves the SERVER's half: a failover slot survives `pg_promote` and its gap still decodes on the new
# primary. This row proves LAZYVIEW's half, which is what that surviving slot is for — the two gates of
# `PgReader::connect`, in front of `START_REPLICATION`, judging a branch a server actually made:
#
#   - a cursor saved AT the fork, carrying the pre-promote timeline, resumes: the reader really opens a
#     walsender on the promoted node (the leg reads `active` back from pg_replication_slots, so a verdict
#     that never asked for WAL cannot pass), delivers the whole gap through its own row decoder — the
#     ids, in order, cross-read against the table on the new primary — and the position its next save
#     would write carries the NEW timeline, which is the fact that keeps a second promote from replaying
#     this one's WAL;
#   - a cursor PAST the fork stops: the row behind it was written on the old primary after the promote
#     (a switchover leaves it alive and still writing, which is the only way "a position on the dead
#     side" is a position that exists rather than a number the test made up), and the leg reads that row
#     back ABSENT from the new primary, which is what makes the stop the right answer instead of a
#     precaution. Its line names the switch point, the gone position, and the rebuild-once way out;
#   - and the ORDER of the gates is pinned, not assumed: asked about that same row and position ALONE,
#     `slot::admission` answers `Usable` — the row is there, it is ours, its WAL is reservable and its
#     flush position sits BEHIND the saved one, which is the shape a resume wants. The slot says nothing
#     about another branch, so without the identity gate in front of it the run would have sent
#     `START_REPLICATION ... AT <pos>` for a position this timeline does not mean. The leg pins that
#     `Usable` beside the branch line the run actually got, which is the only proof the order is real.
#
# WHY A ROW OF ITS OWN, WHEN 23 ALREADY PROMOTES. A standby is promotable once per pair: the trio has to
# come back from scratch (`scripts/pg-ha-pair.sh reset`), so 23 and this row cannot share a bring-up,
# and putting both tests in one invocation would have one of them promote a node the other already
# promoted. Both halves of THIS claim are one test, though: one fork, seen from both sides, because the
# same history file has to let a position before the switch point through AND stop a position past it —
# split across two resets, one half could pass on a topology the other never saw.
#
# REQUIRE_PG_HA=1 + STRICT=pgsrc_ + the by-name grep: a SKIP of this test is red here.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=failover-resume-gate
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_failover -- --color never --exact pgsrc_failover_the_resume_gate_judges_both_sides_of_a_real_fork "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_failover pgsrc_failover_the_resume_gate_judges_both_sides_of_a_real_fork pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_failover.rs tests/common/pg_ha.rs scripts/pg-ha-pair.sh)
PGSRC_PATH_UNITS="base lts pgsrc"
pgsrc_leg_env() { # the trio this row promotes, brought up by the script that owns its ordering, reset
                  # first for the same reason 23-failover-promote resets: the node this row promotes
                  # cannot be promoted again, so a reused trio is not a trio.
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
