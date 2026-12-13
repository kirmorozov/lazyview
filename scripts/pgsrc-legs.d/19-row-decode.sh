#!/usr/bin/env bash
# ci-run-block: integration-pgsrc row decode, one column per type family (pg17 + pg18 + pg19, blocking)
# ROW DECODE, ONE COLUMN PER TYPE FAMILY
#
# (6h) The S2h row decode (tests/pgsrc_items.rs, the same binary), same three pins, same gate.
# This is the layer the two above stop at: the record's CELLS. One column of every type family a
# PostgreSQL column has comes out of a live slot as a Datum the core keys and binds by, so the
# ground truth is the server's own rendering of each type (a numeric(10,2)'s trailing zero,
# jsonb's normalised spacing, bytea's \x, a time with its fraction trimmed) read through the
# catalog pair catalog_types answered from pg_attribute — none of which a lib test holding
# hand-built bytes can pin. Both images of an UPDATE and of a DELETE are read (REPLICA IDENTITY
# FULL), every nullable column of every family has a live NULL, and a table whose identity is
# not FULL comes back fenced with a reason instead of a half-applied record. REQUIRE_PG=1 +
# STRICT=pgsrc_ + grep by name, so a skip cannot be green.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=row-decode
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_items -- --color never --exact pgsrc_decoded_row_reads_every_type_family_the_server_prints "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_items pgsrc_decoded_row_reads_every_type_family_the_server_prints pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_items.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
