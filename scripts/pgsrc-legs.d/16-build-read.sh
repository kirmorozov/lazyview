#!/usr/bin/env bash
# ci-run-block: integration-pgsrc build read of a PostgreSQL source (pg17 + pg18 + pg19, blocking)
# BUILD READ
#
# (12) The build read of a PostgreSQL source (tests/pgsrc_source_select.rs, S3b's SQL seam, #57):
# same three pins, same require-by-name gate. What the legs above prove is the slot and the
# stream; this one proves the SQL the first build runs. Each case plans a view with the analyzer
# over tables it read from pg_catalog, renders the plan (ViewPlan::select_sql, the hidden unit and
# lineage columns included), asks dialect::postgres::source_select for the read of it -- the
# counterpart of the MySQL family's epoch SELECT, with no epoch column and a ::text on every item,
# D1/D5 -- and runs that text on the server: every result column must come back as text (that is
# what lets the read ask the driver for a String of each, no with-* type feature), every label must
# be the name the plan gives the column, and the cells must be the rows, NULLs included, in the
# session of the target module's session_setup GUCs. The session runs on a plan the analyzer wrote,
# so what is green here is what S3b will run. The last case is the refusal: a plan whose item
# carries no name gets an error naming the item, and the same case proves the plan's own text is
# not SQL this server runs (its hidden unit column is quoted the other family's way), which is why
# the read is a Result and not a text that quietly falls back. The map row is the filter this leg
# runs by: pgsrc_source_select_.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=build-read
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_source_select -- --color never --exact pgsrc_source_select_reads_a_join_plan_as_text pgsrc_source_select_reads_an_aggregate_plan pgsrc_source_select_reads_a_full_refresh_plan pgsrc_source_select_reads_aliased_expressions_and_distinct pgsrc_source_select_reads_a_left_join_extension_as_null pgsrc_source_select_reads_every_type_as_its_server_text pgsrc_source_select_refuses_an_unnamed_item pgsrc_source_select_runs_every_statement_kind "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_source_select pgsrc_source_select_ pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_source_select.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
