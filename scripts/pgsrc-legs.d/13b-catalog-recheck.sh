#!/usr/bin/env bash
# ci-run-block: integration-pgsrc catalog re-check (pg17 + pg18 + pg19, blocking)
# CATALOG RE-CHECK
#
# (9c) The S3d catalog re-check (tests/pgsrc_ddl_check.rs), same three pins, same gate. This is the
# layer above the item layer that answers a question the stream never carries: PostgreSQL's logical
# decoder says nothing about DDL, so the one `pg_catalog.pg_attribute` statement of the flush is
# what notices a table this session decodes rows of has changed underneath it. The live leg holds a
# slot open through `ADD COLUMN`, `ALTER COLUMN … TYPE`, `DROP COLUMN` and `DROP TABLE` and asserts
# each is found as the kind it is (an added column and a retype re-plan, a dropped column and a
# dropped table are losses whose next read fails), that the relation the re-check reported answers
# nothing until `pgoutput` describes it again on its own next row, that a `RENAME COLUMN` is found as
# nothing at all, and that a loss is reported by one flush and not by every flush after it. Only the
# catalog ANSWER is proved here: the statement COUNT the module doc promises the owner — zero per
# event, exactly one per flush, the typed single-round-trip form — is proved in the lib tests by a
# statement-log seam that counts what the code sends, never by reading `pg_stat_database`, which
# flushes on its own timer and so can only undercount before a flush (S3d, #57). REQUIRE_PG=1 +
# STRICT=pgsrc_ + grep by name, so a skip cannot be green. The command filters NOTHING: main's
# (6f) step ran the WHOLE pgsrc_ddl_check binary (-- --color never, 29 tests: this live one plus
# the 28 tests/common cases compiled into every suite binary), so PGSRC_WHOLE=1 does the same and
# the by-name grep of the live test comes from the PGSRC_LEGS row below (the run and --check read
# it there). --exact on the one name here had silently dropped the other 28 x pg17/18/19: the
# count diff of lv-super (tmp/lvs-ci-count-diff.sh 725 'postgres source') caught what every
# name-level check missed -- 262 passed on main became 178 here.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=ddl-check
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_WHOLE="1"
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_ddl_check -- --color never "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_ddl_check pgsrc_ddl_check_finds_a_changed_definition_and_a_lost_one_on_a_live_server pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_ddl_check.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
