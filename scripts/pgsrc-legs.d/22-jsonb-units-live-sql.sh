#!/usr/bin/env bash
# ci-run-block: integration-pgsrc jsonb and text unit keys live SQL leg (pg17 + pg18 + pg19, blocking)
# JSONB AND TEXT UNIT KEYS LIVE SQL LEG
#
# (6j) The jsonb and text unit keys (S4e, #57): the four legs of the in-crate src/pgsrc/jsonb_units.rs,
# gated like fn_vocab's, bind a unit filter's keys the way `target::postgres`'s `filter_bind` does —
# untyped text parameters in the target's own `Param` shape — and measure on the three majors the source
# floor keeps that a `jsonb` column equals such a parameter by `jsonb` value in the single `(c) = $n`
# and in the multi-row `(g, c) IN (($1,$2),($3,$4))` the engine's filter for several units is (the two
# shapes a MySQL-family target refuses a jsonb unit for: MySQL's `IN` list compares JSON by
# representation, MariaDB's filter compares as text), that `->` is `jsonb` while `->>` is unquoted
# `text` (the byte equality a plain unit rests on on either family), and that a `jsonb_*` function
# result compares by value like the column — the arm the MariaDB asymmetry refuses on the MySQL family.
# The fourth leg measures the limit of that claim, because a unit key is exactly where it bites:
# `jsonb` equality compares numbers numerically, so `{"a": 1}`, `{"a": 1.0}` and `{"a": 1.00}` are one
# value with three printed texts, while the MV's key is the printed text (the target's read asks every
# column as `<col>::text`) — the non-faithful type of the determinism classifier's R12. It asserts the
# group structure and the counts under `jsonb` equality, that the MV's own `jsonb` key index refuses a
# second spelling of a stored unit (`23505`, so an insert-before-delete refresh fails loudly instead of
# duplicating), that the refresh's DELETE asked with the other spelling of a unit is exactly its one
# row, and that a spelling-only UPDATE moves the stored text while the matched rows do not move: a
# jsonb unit key converges but is not printed-canonical. It also reads the two JSON types back from
# `pg_catalog`, because `crate::pgsrc::catalog` calls both of them "json" and `GROUP BY` over a `json`
# column is the server's own `42883` — the flag's promise is `jsonb`'s and the neutral name cannot say
# so. REQUIRE_PG=1 so a missing server fails, STRICT=pgsrc_ so a SKIP fails, and the by-name grep
# beside the runner's count gate. The filter is the whole module, so rule 5 of scripts/ci-cells.sh asks
# every new leg of it to be named here too — a leg that stops running turns red instead of vanishing
# quietly. A group cell has no PostgreSQL source to ask, so each of these would only print a SKIP for
# the guard of #285 to turn red: they are legs of pgsrc alone and land in the cells' --skip list. The
# analyzer's half of the same claims — the two refusals the flag turns into plans, asked of both
# families — is the lib tests in src/analyzer/tests/jsonb_units.rs, which every lib cell runs as part
# of the `lib *` base leg (the `src/analyze*` and `src/pgsrc/*` MAP rules both route base), so this leg
# needs no MAP rule of its own.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=pgsrc-jsonb-units
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --test-threads=1 --exact --nocapture pgsrc::jsonb_units::a_jsonb_column_equals_an_untyped_parameter_by_value pgsrc::jsonb_units::the_arrows_split_jsonb_from_unquoted_text pgsrc::jsonb_units::a_jsonb_function_result_compares_by_value pgsrc::jsonb_units::a_spelling_only_change_keeps_one_jsonb_unit "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "lib pgsrc::jsonb_units:: pgsrc"
)
