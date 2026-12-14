#!/usr/bin/env bash
# ci-run-block: integration-pgsrc logical replication smoke (pg17 + pg18 + pg19, blocking)
# LOGICAL REPLICATION SMOKE
#
# (3) The phase-3 logical-replication smoke on the live pin, per source major: the three majors the
# source floor keeps (pg17 + pg18, then pg19 the latest GA). It creates the replication slot +
# publication on the live pin, streams a pgoutput INSERT/UPDATE/DELETE out of the slot and decodes
# it end to end with the crate's public lazyview::pgoutput decoder, asserting the row images
# round-trip. Each version gets its own server via LAZYVIEW_TEST_PG_DSNS (its own host port),
# LAZYVIEW_TEST_REQUIRE_PG=1 (a missing server fails) and LAZYVIEW_TEST_STRICT=pgsrc_ (a SKIP
# fails), so a missing or skipped run fails the grep gate. The binaries came from the build-tests
# artifact; each version only runs (fast). pg19's smoke was continue-on-error while the major was
# the postgres:19rc2 pre-release; the matrix rule made it blocking the moment 19.0 shipped.
# Rule 2 of scripts/ci-cells.sh fails when this leg runs where the suite's path rule does not
# route, and rule 7 pins both sides from the map.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=smoke
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_replication -- --color never --exact pgsrc_replication_decodes_insert_update_delete "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_replication pgsrc_replication_decodes_insert_update_delete pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_replication.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
