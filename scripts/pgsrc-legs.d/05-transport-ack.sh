#!/usr/bin/env bash
# ci-run-block: integration-pgsrc transport stream + ack (pg17 + pg18 + pg19, blocking)
# TRANSPORT ACK
#
# (4) The S2a walsender transport leg on the live pin, per source major (the three majors the
# floor keeps, same grid and same require-by-name gate as the smoke). tests/pgsrc_transport.rs
# drives the transport exactly as the engine will: a walsender session (replication=database
# startup), the floor's version read, CREATE_REPLICATION_SLOT + START_REPLICATION on that session,
# one committed INSERT streamed out of the slot, then acknowledge(commit.end) -- and the assertion
# is made on the SERVER: pg_replication_slots.confirmed_flush_lsn must BE the acked position. This
# is the standby status update, the one message the SQL smoke's
# pg_logical_slot_peek_binary_changes never sends, so it is the only leg that proves WAL is
# actually released. REQUIRE_PG=1 (a missing server fails) + STRICT=pgsrc_ (a SKIP of a pgsrc_ test
# fails) + the grep gate (it must run for real and pass): a skip cannot be green. Objects are named
# per run and torn down before the asserts, so nothing is left on the shared server and this leg
# does not disturb the smoke that runs beside it.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=transport
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_transport -- --color never --exact pgsrc_transport_streams_a_commit_and_acks_it_to_the_server "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_transport pgsrc_transport_streams_a_commit_and_acks_it_to_the_server pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_transport.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
