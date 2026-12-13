#!/usr/bin/env bash
# ci-run-block: integration-pgsrc the publication decides a TRUNCATE (pg17 + pg18 + pg19, blocking)
# PUBLICATION DECIDES TRUNCATE
#
# (9d) The publication, not a capability flag, is what decides a TRUNCATE (#668's follow-up), same
# three pins, same gate. `SourceCaps::truncate_logged` answers the STATEMENT question -- its only
# reader is the engine's statement arm, which asks a query text its first keyword -- so a PostgreSQL
# source answers `false` and the copy-set twin answers the same (the lib tests
# `truncate_logged_answers_the_statement_and_the_publication_is_the_gate`,
# `the_copy_set_and_the_preflight_agree_on_one_caps` and
# `the_truncate_flag_answers_the_statement_for_each_flavor` pin the words and both homes). What the
# publication decides is whether pgoutput's `Truncate` message arrives at all, and this reads that
# twice over on ONE table under TWO publications: with `truncate` in the publish list the statement
# is an item of its own, in a transaction of its own, carrying no rows of the truncated table;
# without it the same statement on the same table arrives as NOTHING. Both halves are bounded by the
# stream's own order, not a wait -- a marker INSERT committed after the TRUNCATE closes the read, and
# that commit's LSN is checked against `pg_current_wal_lsn()` read right after the TRUNCATE, so
# "nothing" means the stream passed the position and said nothing rather than stalled. That silence
# is exactly what the connect pre-flight refuses (the "connect preflight" leg: a publication without
# truncate), so a source is never left with a view sitting on rows the source emptied and no message
# to say so. REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip cannot be green.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=publication-truncate
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_items -- --color never --exact pgsrc_items_a_truncate_arrives_only_from_a_publication_that_publishes_it "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_items pgsrc_items_a_truncate_arrives_only_from_a_publication_that_publishes_it pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_items.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
