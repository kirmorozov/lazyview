#!/usr/bin/env bash
# ci-run-block: integration-pgsrc GROUP BY scoping live SQL leg (pg17 + pg18 + pg19, blocking)
# GROUP BY SCOPING LIVE SQL LEG
#
# (6i) The GROUP BY scoping legs (S4d, #57): the in-crate src/pgsrc/group_scope.rs, gated like
# fn_vocab's, run on a live server the statements whose answers `dialect::Scoping::POSTGRES` carries
# -- `GROUP BY <alias>` resolving to the expression it names while `HAVING <alias>` on the same
# statement answers 42703 (so the PostgreSQL family splits the two clauses MySQL joins); a grouped
# PRIMARY KEY -- single or composite -- letting the select list name that table's other columns while
# a UNIQUE NOT NULL key, a nullable UNIQUE, half a composite key, an expression on a key, a non-key
# column and another table's key in a join all answer 42803 (so the analyzer's merge trusts the
# primary key and nothing beside it); and LATERAL plus SELECT DISTINCT ON running on the server while
# lazyview refuses both by name -- on the three majors the source floor keeps (pg17, pg18, pg19).
# Like the catalog and fn_vocab legs above: same grid, LAZYVIEW_TEST_REQUIRE_PG=1 so a missing server
# fails, LAZYVIEW_TEST_STRICT=pgsrc_ so a SKIP fails, and the same grep-by-name belt beside the
# runner's count gate. The filter is the whole module, so rule 5 of scripts/ci-cells.sh asks every new
# leg of it to be named here too -- a leg that stops running turns red instead of vanishing quietly.
# A group cell has no PostgreSQL source to ask, so each of these would only print a SKIP for the
# guard of #285 to turn red: they are legs of pgsrc alone and land in the cells' --skip list.
# The analyzer's half of the same claims -- the plans the flags produce, both directions of each --
# is the lib tests in src/analyzer/tests/group_scope.rs, which every lib cell runs as part of the
# `lib *` base leg (the `src/analyze*` and `src/pgsrc/*` MAP rules both route base), so this leg
# needs no MAP rule of its own.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=pgsrc-group-scope
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --test-threads=1 --exact --nocapture pgsrc::group_scope::output_aliases_resolve_in_group_by_and_not_in_having pgsrc::group_scope::a_grouped_primary_key_determines_the_row_and_a_key_beside_it_does_not pgsrc::group_scope::lateral_and_distinct_on_run_on_the_server "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "lib pgsrc::group_scope:: pgsrc"
)
