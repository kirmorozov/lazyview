#!/usr/bin/env bash
# ci-run-block: integration-pgsrc failover with lazyview's tables on the source (pg17 + pg18 + pg19, blocking)
# META ON SOURCE FAILOVER
#
# Failover finding E (tests/pgsrc_failover_meta.rs, lv-super's S5 ruling of 2026-12-28): with the
# control store unset, lazyview's own tables live on the source cluster, so every status save is WAL of
# the source, written after the position it saves. The leg parks one save in the in-process relay,
# pauses the primary's physical walsender once the standby holds the row the save is about, lets the
# save commit on the primary only, and promotes the standby. The restart must be ADMITTED on the
# promoted node (no `Recreated`), read exactly the changes past the cursor that node holds, and the
# promoted slot must confirm past them. Before the fix the restart stopped with `Recreated`: the
# standby's copy of the slot carried the acked row while its status row was one save older.
#
# The trio is reset per major by scripts/pg-ha-pair.sh, which also prints the primary's container
# (the pause is a SIGSTOP sent inside it; the slot-sync worker keeps working, it is an ordinary
# connection). REQUIRE_PG_HA=1 + STRICT=pgsrc_ + the by-name grep: a SKIP of this test is red here.
#
# One row of the PostgreSQL-as-source matrix; field format: the header of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=meta-on-source-failover
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_failover_meta -- --color never --test-threads=1 --exact pgsrc_failover_meta_on_source_resumes_after_promotion "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_failover_meta pgsrc_failover_meta_on_source_resumes_after_promotion pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_failover_meta.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
pgsrc_leg_env() { # the trio this row promotes, reset; its two DSNs and the primary's container exported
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
