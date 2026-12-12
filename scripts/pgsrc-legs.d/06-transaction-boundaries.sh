#!/usr/bin/env bash
# ci-run-block: integration-pgsrc transaction boundaries + heartbeat (pg17 + pg18 + pg19, blocking)
# TRANSACTION BOUNDARIES
#
# (4b) The S2g boundary leg, live on the same three pins: a transaction arrives WHOLE and IN ORDER
# -- Begin { xid, final_lsn }, the row events, then the Commit that closes them (its end just past
# the commit record the Begin's final_lsn points at) -- an idle session between two commits is
# heard as Heartbeat beats, and a transaction the publication does not publish is never heard at
# all. This is the contract the item layer (src/pgsrc/stream.rs) is built on, so it is proven on a
# real slot: the xid PostgreSQL writes only in the Begin record, the pair that proves nothing
# between the boundaries was swallowed, and the beats on a session whose wal_sender_timeout the DSN
# itself set to 1 s (a loop that stopped answering a requested keepalive inside that second loses
# its session). Same gate as the transport leg: REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a
# skip cannot be green.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=boundaries
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_transport -- --color never --exact pgsrc_transport_streams_a_transaction_whole_with_beats_between_commits "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_transport pgsrc_transport_streams_a_transaction_whole_with_beats_between_commits pgsrc"
)
