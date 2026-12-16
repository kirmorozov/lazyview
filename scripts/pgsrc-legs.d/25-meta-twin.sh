#!/usr/bin/env bash
# ci-run-block: integration-pgsrc meta twin accessors (pg17 + pg18 + pg19, blocking)
# META TWIN ACCESSORS
#
# (M1a of #57) The twelve PostgreSQL twins in src/meta/postgres.rs — serve_rebuild, set_state,
# mark_all_error, set_last_error, the four index setters, delete_stale_state, touch_refreshed,
# save_position_pair, load_position_row — proven to round-trip against a real server, and the
# identity-bearing cursor (the LSN plus its `[g=…]` cluster identity) proven to survive a save and a
# load whole. Each is the PostgreSQL arm of a MySQL twin in src/meta.rs; a lib test reads the
# rendered SQL back, but only the server says the statement does to a row what the MySQL arm does.
# These three are the PostgreSQL-only half: the sequence runs on the target alone. The cross-family
# test in the same binary (pgsrc_meta_twin_matches_mysql_field_by_field) runs the IDENTICAL sequence
# through both families and compares the rows field by field — it needs a MySQL server, so it lives
# in integration-pg, the job that boots mysql84 and pg17/18/19 together, not on this line. What this
# line proves is that the twins are not dead code the MySQL comparison could hide: they round-trip
# on every major the source floor keeps. REQUIRE_PG=1 + STRICT=pgsrc_meta_twin_ + the grep gate: a
# skip cannot be green.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=meta-twin
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_meta_twin_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_meta_twin -- --color never --exact pgsrc_meta_twin_accessors_round_trip_on_postgres pgsrc_meta_twin_cursor_identity_survives_save_and_load pgsrc_meta_twin_save_position_pair_moves_only_the_time "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_meta_twin pgsrc_meta_twin_accessors_round_trip_on_postgres pgsrc"
  "pgsrc_meta_twin pgsrc_meta_twin_cursor_identity_survives_save_and_load pgsrc"
  "pgsrc_meta_twin pgsrc_meta_twin_save_position_pair_moves_only_the_time pgsrc"
)
# `pg` beside the pgsrc trio: the cross-family leg of this suite runs in integration-pg (the step
# of .github/workflows/ci.yml that boots mysql84 next to the PG major), so a change to the suite has
# to select that job too — rule 2 of scripts/ci-cells.sh --self-test pins the two sides together.
# The order matters: scripts/ci-cells.sh's pgsrc_rules_table() reads PGSRC_PATH_UNITS as it goes and
# a line below PGSRC_PATHS would never reach it (the rule would silently fall back to base lts pgsrc).
PGSRC_PATH_UNITS="base lts pgsrc pg"
PGSRC_PATHS=(tests/pgsrc_meta_twin.rs)
