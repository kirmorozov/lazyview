#!/usr/bin/env bash
# ci-run-block: integration-pgsrc catalog live SQL leg (pg17 + pg18 + pg19, blocking)
# CATALOG LIVE SQL
#
# (2) The SQL audit (task_e8ea84d243ab): the live legs of src/pgsrc/catalog.rs' pg_catalog reads,
# in-crate (mod live, the private functions reached directly like the #521 TLS legs), run by name
# per major with REQUIRE_PG=1 (the slot leg's shape). They prove COLUMNS_SQL, the relkind probe
# with its view/materialized-view/sequence refusals, KEYS_SQL and FK_SQL against a real server --
# every catalog statement of the module, plus load_table_pg end to end on a plain table. KEYS_SQL
# was the one bug of its kind this audit found (its pg_constraint join named columns that do not
# exist, a 42703 on every call); S2g part 2 (#689) fixed the join, and these names are that fix's
# proof. REQUIRE_PG=1 fails a missing server; the by-name grep is the belt; and because the log
# runs --nocapture, the printed SKIP line is refused by name too (this row's step had no STRICT
# prefix to refuse it with). The lib legs of the same module live in the "postgres source code"
# leg; the map row for this one is `lib pgsrc::catalog::live::`, unit pgsrc alone: a group cell has
# no PostgreSQL source, so there these tests would only print a SKIP for the guard of #285 to turn
# red.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=pgsrc-catalog
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --test-threads=1 --exact --nocapture pgsrc::catalog::live::columns_probe_reads_a_live_table pgsrc::catalog::live::load_table_pg_refuses_view_matview_sequence_and_nothing pgsrc::catalog::live::foreign_keys_probe_reads_a_live_pair pgsrc::catalog::live::keys_probe_reads_a_live_table pgsrc::catalog::live::load_table_pg_reads_a_plain_table "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "lib pgsrc::catalog::live:: pgsrc"
)
