#!/usr/bin/env bash
# ci-run-block: integration-pgsrc generic arm + position (pg17 + pg18 + pg19, blocking)
# GENERIC ARM
#
# (8b) The S2g generic arm (tests/pgsrc_items.rs, the same binary), same three pins, same gate.
# This is the layer above the item layer: what the engine matches on. The arm chosen at connect is
# the PostgreSQL one, the item survives the SourceItem::Postgres wrap (boundaries, the row's own
# record, the commit's cursor), and the position a flush persists is the same LSN the commit's
# cursor carries -- the two forms of the resume point cannot tell two stories, which is the
# property PR S3c's resume builds on. The arm's other half -- that a change is still refused, because
# nothing hands a decoded image to the core's feeds until PR S2j's feed (the refusal names S2h's
# decode, S2j's feed and the S5d-2 config gate), and that the config keeps a
# postgres:// source out of the engine entirely -- is the four names under engine::stream::tests::
# that the "postgres source code" leg runs and greps by name.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=generic
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_items -- --color never --exact pgsrc_reader_streams_postgres_items_through_the_generic_arm "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_items pgsrc_reader_streams_postgres_items_through_the_generic_arm pgsrc"
)
