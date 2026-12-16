#!/usr/bin/env bash
# ci-run-block: integration-pgsrc the xid fence (pg17 + pg18 + pg19, blocking)
# XID FENCE
#
# (9) The S3a xid visibility fence (tests/pgsrc_fence.rs), same three pins, same gate. What only
# the server can answer for: that its current snapshot does not see a transaction a second session
# holds open (the one state a flush must not read over), that it sees the same xid the moment that
# session commits, that the reader's own committed batch stays Exact while an unrelated transaction is
# open, and that the rule the fence judges by is the server's own pg_visible_in_snapshot, also for a
# cluster past its first 2^32 transaction ids (literal snapshots, so none has to be aged). The
# dead-session shape (Unknown with the error kept, transient for the one retry policy, no panic and no
# hang) and the no-query proof for an empty batch (asked on a dead session: any query at all would
# have failed) run here too; the decisions are the names under pgsrc::fence::tests:: of the
# "postgres source code" leg.
# REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip cannot be green.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=fence
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_fence -- --color never --exact pgsrc_fence_committed_transactions_are_exact_and_a_held_open_one_is_not_yet pgsrc_fence_a_session_that_cannot_be_asked_is_unknown_not_a_failure pgsrc_fence_a_snapshot_sees_what_the_server_says_past_the_first_epoch "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_fence pgsrc_fence_committed_transactions_are_exact_and_a_held_open_one_is_not_yet pgsrc"
  "pgsrc_fence pgsrc_fence_a_session_that_cannot_be_asked_is_unknown_not_a_failure pgsrc"
  "pgsrc_fence pgsrc_fence_a_snapshot_sees_what_the_server_says_past_the_first_epoch pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_fence.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
