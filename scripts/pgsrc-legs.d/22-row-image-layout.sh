#!/usr/bin/env bash
# ci-run-block: integration-pgsrc a row's two widths, the catalog's and the image's (pg17 + pg18 + pg19, blocking)
# A ROW'S TWO WIDTHS, THE CATALOG'S AND THE IMAGE'S
#
# (6i) The width a pgoutput record is read by, from the live server (PR S2j; tests/pgsrc_items.rs,
# the same binary), same three pins, same gate. A PostgreSQL row has TWO widths and only one of them
# is the shape a plan was built against: the relation's `Relation` message publishes the columns
# pgoutput actually sends, while every plan, every occurrence and every refusal key comes from
# `crate::catalog`. They agree for an ordinary table and differ for exactly one thing a publisher
# allows — a STORED generated column, which is in the catalog and in no tuple (probed on 17.12, and
# the reason `source::image_layouts(Flavor::Postgres)` is `[Skip::None, Skip::Base]` rather than one
# layout). This reads both sides of that on live slots: a plain table's image is identity (no layout
# map, `RowImages::image()` answers `None`, so its rows go to the positional reader), and the same
# table with a STORED generated column publishes base-only cells — a map exists, the generated
# column's catalog slot answers `None` from it, the tuple is two cells where the catalog has three
# columns. Hand-built bytes cannot pin the middle fact: only the server decides which columns leave
# the tuple, and a feed that indexed a compacted image by catalog position would read the column
# after the gap as the generated one. So the capability line S2j feeds on — a compacted image is
# reconciled by the layout map and never by the shape, and a plan that cannot be answered that way
# stays on the viewplan executor — is pinned against what pgoutput really sends, on all three majors
# the source floor keeps. REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip cannot be green.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=row-image-layout
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_items -- --color never --exact pgsrc_a_generated_column_is_the_only_thing_that_makes_an_image_mapped "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_items pgsrc_a_generated_column_is_the_only_thing_that_makes_an_image_mapped pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_items.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
