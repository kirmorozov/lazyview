#!/usr/bin/env bash
# ci-run-block: integration-pgsrc function vocabulary live SQL leg (pg17 + pg18 + pg19, blocking)
# FN VOCAB LIVE SQL
#
# (2b) The live SQL leg of the PostgreSQL function vocabulary (S4c, #57; src/pgsrc/fn_vocab.rs):
# the six probes that ask the SERVER what a function is -- that a non-deterministic name is
# volatile on the server, that null-strict names are strict there, that the table-returning kind
# answers match, that the arrow operators follow the JSON rule, that the deterministic names
# are immutable on the server, and that every row of the argument-type signature table agrees -- run by
# name per major, the
# catalog rows' words checked against the catalog itself. REQUIRE_PG=1 fails a missing server,
# STRICT=pgsrc_ fails a skip, and because the log runs --nocapture the printed SKIP line is refused
# by name as well. The map row is `lib pgsrc::fn_vocab::`, unit pgsrc alone: the copy set's own
# tests of the module run in the base cell; only these six need a source.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=pgsrc-fn-vocab
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --test-threads=1 --exact --nocapture pgsrc::fn_vocab::nondeterministic_names_are_volatile_on_the_server pgsrc::fn_vocab::null_strict_names_are_strict_on_the_server pgsrc::fn_vocab::kind_table_return_types_match_the_server pgsrc::fn_vocab::arrow_operators_follow_the_json_rule_on_the_server pgsrc::fn_vocab::deterministic_names_are_immutable_on_the_server pgsrc::fn_vocab::signatures_match_pg_proc_on_every_server "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "lib pgsrc::fn_vocab:: pgsrc"
)
