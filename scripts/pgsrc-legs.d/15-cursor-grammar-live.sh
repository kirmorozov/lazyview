#!/usr/bin/env bash
# ci-run-block: integration-pgsrc cursor grammar live (pg17 + pg18 + pg19, blocking)
# CURSOR GRAMMAR LIVE
#
# (11) The H1 cursor grammar (tests/pgsrc_cursor.rs, the failover plan #57), live on the same three
# pins and the same require-by-name gate. Everything on this line is a READ: the server's own words
# and operators answer for what the copy set (src/source/postgres/cursor.rs) claims -- pg_lsn's
# output must print a Cursor's canonical text unchanged (the live flush position and the edges of
# the range), pg_lsn's subtraction from 0/0 must be the very number the Cursor's pos holds, the <
# and = operators must agree with Cursor::cmp including on the pair where text order flips (0/9
# against 0/10), and pg_control_system with current_database must be what the [g=...] carried
# identity stores and returns byte for byte -- carried, never ordered, which is what lets the H3
# resume verdict be an identity comparison the order never notices. No slot, no publication, no
# table: nothing for a teardown, nothing left on the shared servers. REQUIRE_PG=1 + STRICT=pgsrc_ +
# the grep gate: a skip cannot be green.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=cursor
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_cursor -- --color never --exact pgsrc_cursor_lsn_text_is_the_servers_own_spelling pgsrc_cursor_orders_as_the_server_orders pgsrc_cursor_carried_identity_round_trips_the_servers_own_words "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_cursor pgsrc_cursor_lsn_text_is_the_servers_own_spelling pgsrc"
  "pgsrc_cursor pgsrc_cursor_orders_as_the_server_orders pgsrc"
  "pgsrc_cursor pgsrc_cursor_carried_identity_round_trips_the_servers_own_words pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_cursor.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
