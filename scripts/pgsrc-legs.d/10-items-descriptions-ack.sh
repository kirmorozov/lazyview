#!/usr/bin/env bash
# ci-run-block: integration-pgsrc items + descriptions + ack (pg17 + pg18 + pg19, blocking)
# ITEMS DESCRIPTIONS ACK
#
# (8) The S2g item stream (tests/pgsrc_items.rs), same three pins, same gate. This is the layer
# above the transport: a row's relation OID resolving against pg_catalog through the ordinary
# session beside the walsender (a walsender answers no catalog query, so this is the proof the
# two-session design works), the catalog's own column list coming back for the relation a row
# named, the commit's cursor text being the number the slot then reports as confirmed_flush_lsn
# after the ack, a TRUNCATE arriving as an item of its own in a transaction of its own, and an idle
# session heard as Heartbeats on a wal_sender_timeout=1s session. REQUIRE_PG=1 + STRICT=pgsrc_ +
# grep by name, so a skip cannot be green. The same binary's two other live names are the
# "generic arm + position" and "truncate record + publish list" legs.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=items
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_items -- --color never --exact pgsrc_items_streams_whole_transactions_with_descriptions_and_acks "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_items pgsrc_items_streams_whole_transactions_with_descriptions_and_acks pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_items.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
