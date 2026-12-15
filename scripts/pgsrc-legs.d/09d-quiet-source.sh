#!/usr/bin/env bash
# ci-run-block: integration-pgsrc quiet source (pg17 + pg18 + pg19, blocking)
# QUIET SOURCE
#
# (7d) A stream whose published tables are quiet on a server that is not (tests/pgsrc_stream.rs).
# pgoutput sends nothing for a transaction that touches no published table, only keepalives, so the
# slot used to stay at the last published commit and the server kept all WAL since. What only a server
# can falsify is that a keepalive between transactions really is a position to resume from:
#
#   - `pgsrc_stream_a_quiet_published_table_releases_the_servers_wal`: three WAL segments are written
#     for another table; the slot's confirmed_flush_lsn passes the first one, is never ahead of the
#     saved cursor, and the stream resumes there.
#   - `pgsrc_stream_an_open_transaction_survives_the_idle_position_passing_it`: the idle position moves
#     past the first change of a transaction that is still open; it commits, and both its rows arrive,
#     on the same stream and on one re-opened at the saved position in between.
#   - `pgsrc_stream_a_save_does_not_feed_the_next_one`: every save writes WAL on the source, as with
#     lazyview's own tables there. 200 keepalives ahead of the saved position, and no more saves than
#     the server wrote whole segments meanwhile: none, when nobody else writes.
#
# REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip is never green. The row closes WAL segments
# (pg_switch_wal) and bounds nothing, so it can invalidate no slot another leg holds.
#
# One row of the PostgreSQL-as-source matrix; field format: the header of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=quiet-source
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_stream -- --color never --exact pgsrc_stream_a_quiet_published_table_releases_the_servers_wal pgsrc_stream_an_open_transaction_survives_the_idle_position_passing_it pgsrc_stream_a_save_does_not_feed_the_next_one "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_stream pgsrc_stream_a_quiet_published_table_releases_the_servers_wal pgsrc"
  "pgsrc_stream pgsrc_stream_an_open_transaction_survives_the_idle_position_passing_it pgsrc"
  "pgsrc_stream pgsrc_stream_a_save_does_not_feed_the_next_one pgsrc"
)
