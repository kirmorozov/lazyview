#!/usr/bin/env bash
# ci-run-block: integration-pgsrc the xid fence (pg17 + pg18 + pg19, blocking)
# XID FENCE
#
# (9) The S3a xid visibility fence (tests/pgsrc_fence.rs), same three pins, same gate. What only
# the server can answer for: that pg_current_snapshot inside the REPEATABLE READ transaction is the
# transaction's own snapshot (the premise both statements stand on), that pg_visible_in_snapshot
# answers NO for a transaction a second session holds open (the one state a flush must not read
# over, and the live meaning of NotYet even though pgoutput delivers only committed transactions),
# that the same xid is Exact the moment that session commits, and that the reader's own committed
# batch stays Exact while an unrelated transaction is open (the fold asks about its own xids only).
# The reader fences through PgReader::fence on the batch the stream itself filled, and the ack
# drops those xids with the WAL. The dead-session shape (Unknown with the error kept, transient for
# the one retry policy, no panic and no hang) and the no-query proof for an empty batch (asked on a
# dead session: any query at all would have failed) run here too; the decisions between the
# statements are the ten names under pgsrc::fence::tests:: of the "postgres source code" leg.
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
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_fence -- --color never --exact pgsrc_fence_committed_transactions_are_exact_and_a_held_open_one_is_not_yet pgsrc_fence_a_session_that_cannot_be_asked_is_unknown_not_a_failure "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_fence pgsrc_fence_committed_transactions_are_exact_and_a_held_open_one_is_not_yet pgsrc"
  "pgsrc_fence pgsrc_fence_a_session_that_cannot_be_asked_is_unknown_not_a_failure pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_fence.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
