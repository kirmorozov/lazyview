#!/usr/bin/env bash
# ci-run-block: integration-pgsrc engine definitions (pg17 + pg18 + pg19, blocking)
# ENGINE DEFINITIONS
#
# (E3d) The engine-level proof in tests/pgsrc_engine_defs.rs, with lazyview's own tables in the
# source database and the definitions table in the publication: a view defined while the engine runs
# is built and kept, an edited definition re-plans its view, a removed one drops its view's table; a
# publication that leaves the definitions table out is named at the start with the ALTER PUBLICATION
# the DBA runs. No MySQL server: the store is the source's. The runner supplies each PostgreSQL DSN
# and REQUIRE_PG=1. PGSRC_SKIP_REFUSE=1 makes a skip red.
#
# One row of the PostgreSQL-as-source matrix. The file is sourced by scripts/ci-pgsrc-legs.sh and
# read by scripts/ci-cells.sh and scripts/named-flakes-check.sh; its fields follow that header.
PGSRC_LEG=engine-defs
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_engine_defs -- --color never --test-threads=1 --exact pgsrc_engine_defs_running_engine_sees_definitions pgsrc_engine_defs_unpublished_definitions_are_warned "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_engine_defs pgsrc_engine_defs_ pgsrc"
)
PGSRC_PATH_UNITS="base lts pgsrc"
PGSRC_PATHS=(tests/pgsrc_engine_defs.rs)
