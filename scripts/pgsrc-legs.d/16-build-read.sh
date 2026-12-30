#!/usr/bin/env bash
# ci-run-block: integration-pgsrc build read of a PostgreSQL source (pg17 + pg18 + pg19, blocking)
# BUILD READ
#
# (12) The build read of a PostgreSQL source (tests/pgsrc_source_select.rs): the same three pins
# and require-by-name gate. Each case plans in the PostgreSQL family over the product pg_catalog
# loader and renders the build read from the plan tree, with hidden unit and lineage columns and
# layout labels. The server runs that read and checks text result columns, rows and NULLs. The
# string_agg case proves the text overload live and the bytea overload as a named planning refusal.
# The map row is the filter this leg runs by: pgsrc_source_select_.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=build-read
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_source_select -- --color never --exact pgsrc_source_select_reads_a_join_plan_as_text pgsrc_source_select_reads_an_aggregate_plan pgsrc_source_select_reads_a_full_refresh_plan pgsrc_source_select_reads_aliased_expressions_and_distinct pgsrc_source_select_reads_a_left_join_extension_as_null pgsrc_source_select_reads_every_type_as_its_server_text pgsrc_source_select_labels_an_unnamed_item pgsrc_source_select_string_agg_overloads pgsrc_source_select_runs_every_statement_kind "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_source_select pgsrc_source_select_ pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_source_select.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
