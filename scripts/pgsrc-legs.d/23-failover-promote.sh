#!/usr/bin/env bash
# ci-run-block: integration-pgsrc failover promotion (pg17 + pg18 + pg19, blocking)
# FAILOVER PROMOTE
#
# (24) The promotion row (tests/pgsrc_failover.rs): the leg no single server can run, on a pair no
# other row starts. A PG17+ failover logical slot is made on a streaming primary, mirrored to its
# physical standby, and the standby is then PROMOTED FOR REAL with `pg_promote`. What is asserted is
# the gap: rows written on the primary and NEVER consumed there must still decode out of the resumed
# slot on the NEW primary, at or past the position the old primary confirmed, with `wal_status` still
# reservable — the silent-gap class the resume gates exist to catch, and the reason the primary keeps its
# own half of `synchronized_standby_slots` (it is what retains the WAL the standby's synchronized copy
# still needs). Server identity is proven with it: the promoted node's timeline id grows by exactly
# one and its `NNNNNNNN.history` file names the timeline it branched from and the switch-point LSN.
#
# Three server behaviors this row exists to pin, each measured on the pair (see the compose file's
# pg-ha block and tests/common/pg_ha.rs): the failover slot has to synchronize BEFORE catalog churn,
# or the standby's sync worker refuses it forever; hand-off is gated on the STANDBY's own row because
# the primary's `synced` renders false even beside a perfect copy (docs 17 §52.19); and a promoted
# node keeps naming the vanished standby in `synchronized_standby_slots`, so PG17 makes logical
# decoding wait for a confirmation that can never arrive — the leg pins that wait (bounded by the
# server's own `statement_timeout`, never left to hang) and then applies the operator's fix, which is
# restart-free only because the pair config came from postgresql.auto.conf and not the command line.
#
# WHY THE LEG OWNS ITS SERVERS. The trio sits behind the compose `pg-ha` profile and is in no job's
# SERVICES, so this is the only place that starts it — through scripts/pg-ha-pair.sh, the same script
# a developer runs, which waits on each stage's own condition (primary healthy → init exits 0 → standby
# healthy) and names the stage that failed rather than running a promotion against a half-built pair
# (#489's rule). It resets the pair first: a promoted standby cannot be promoted a second time, so a
# reused trio is not a trio. That also keeps six containers off every pull request that does not
# touch the PostgreSQL source — the row runs when the pgsrc scope runs, which is when its own paths
# changed (PGSRC_PATHS below) — and a row that needs its own topology is exactly what the profile is
# for. REQUIRE_PG_HA=1 + STRICT=pgsrc_ + the by-name grep: a SKIP of this test is red here.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=failover-promote
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_failover -- --color never --exact pgsrc_failover_failover_slot_resumes_after_promotion "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_failover pgsrc_failover_failover_slot_resumes_after_promotion pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_failover.rs tests/common/pg_ha.rs scripts/pg-ha-pair.sh)
PGSRC_PATH_UNITS="base lts pgsrc"
pgsrc_leg_env() { # the pair this row proves its claim on: brought up here, by the script that owns
                  # the trio's ordering, with the two DSNs that address its sides exported for the test.
                  # The standby's DSN is also the NEW primary's afterwards — promotion is in place, so
                  # the published port keeps hosting the same node out of recovery.
  local major=$1 out line
  # `reset`, not `up`: a pair that already ran this row has a promoted node in it, and a promoted node
  # cannot be promoted again — so the trio is brought back from scratch (volumes dropped, init redoes
  # the basebackup) rather than reused. reset ends by bringing the trio up.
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
