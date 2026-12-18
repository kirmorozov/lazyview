#!/usr/bin/env bash
# ci-run-block: integration-pgsrc resume guard verdict code leg (offline, blocking)
# RESUME GUARD VERDICT CODE LEG
#
# (H3) The lib truth table of the resume guard (issue #57, PR H3): every line of its decision table
# as its own test, run by name so a renamed or skipped one is red here and not an empty green. The
# lines are: another cluster (`system_identifier` differs) stops on any timeline; same cluster same
# timeline goes on; a newer timeline with the saved position AT the branch point goes on, and one
# byte BEFORE it; a saved position one byte PAST the branch point stops, naming the point and the
# gone position; and the point that decides is the saved timeline's OWN fork (the recorded history
# names two ancestors, 1 and 2, so a position saved on 1 is judged at `0/2000190`, not at the later
# fork into 3). Three more lines are the honest stops where the guard cannot prove anything rather
# than guess: a saved timeline the history never names as an ancestor (or one above the server's)
# stops with no point to name, and a skipped timeline NUMBER — PostgreSQL allocates the next id
# from the files on disk, so after an abandoned promote to 2 the next promote from 1 is 3 with a
# single-line file `1 <lsn> <reason>` — must read as 1's fork, not as a hole in the chain. Two more
# pin the two ends of the guard meeting: what a stream SAVES is what its own CHECK reads (the text
# `ClusterIdentity::cursor_text` renders parses back through `resume::saved` into the very `Saved`
# `verdict` judges, so the save side and the check side cannot each agree with their own fixture and
# disagree with each other), and a cursor whose identity HAS been compared but which carries no
# timeline — every row written before the field existed, and every row a human edited — goes ON,
# because inventing a branch to judge would stop every deployment on an upgrade and fail every
# promoted server on an ordinary restart. The rest
# pin what the two sides of the comparison hold: the carried field's grammar as H1 wrote it
# (identity, a colon-bearing database kept whole, the promoted `:timeline=N` suffix, and a
# `timeline=` part whose digits are not digits staying part of the database name), the two
# `Unproven` answers of a cursor with no identity (which name the row that has to save it,
# `_lazyview_status.binlog_cursor`, the column `meta::postgres::save_position_sql` writes), and the
# history parser on the bytes a REAL promoted pg17.12 wrote — tab-separated, a blank line between
# the two hops, reasons with spaces in them, a file that ends without a newline — where any line
# that is not whole is an error naming its number, never a quietly skipped line (a half-parsed
# history is a guessed branch point, and a guard that guesses is the thing this whole plan is
# written against).
#
# Every one of these runs without a server, so this is an offline row of the lib binary (the shape
# of scripts/pgsrc-legs.d/07-walsender-loop.sh and 22-jsonb-units-live-sql.sh): the facts are the
# recorded file and hand-built `ServerFacts`. The live promote is a row of its own
# (scripts/pgsrc-legs.d/23-failover-promote.sh for the server's half, 23d-failover-resume-gate.sh for
# these gates across a real fork), so nothing here pretends a single server can move a timeline. The module's code
# needs no MAP rule of its own: `src/pgsrc/*` already routes base, and the row carries `base pgsrc`
# because a group cell runs these tests as happily as a pgsrc cell does.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=resume-verdict-code
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --exact pgsrc::resume::tests::another_cluster_stops_and_names_both_sides pgsrc::resume::tests::same_cluster_same_timeline_goes_on pgsrc::resume::tests::at_or_before_the_branch_point_goes_on pgsrc::resume::tests::one_byte_past_the_branch_point_stops pgsrc::resume::tests::the_branch_point_is_the_saved_timelines_own_fork pgsrc::resume::tests::a_saved_timeline_ahead_of_the_server_stops_without_a_point pgsrc::resume::tests::a_skipped_timeline_number_is_not_a_gap_in_the_history pgsrc::resume::tests::a_saved_timeline_the_history_does_not_name_stops pgsrc::resume::tests::no_saved_identity_is_unproven_and_names_the_row_that_saves_it pgsrc::resume::tests::a_carried_field_that_is_not_an_identity_is_unproven_too pgsrc::resume::tests::no_saved_timeline_goes_on_because_the_identity_was_checked pgsrc::resume::tests::what_a_stream_saves_its_own_check_reads pgsrc::resume::tests::the_saved_side_reads_the_h1_carried_field pgsrc::resume::tests::a_cursor_without_a_position_has_nothing_to_verify pgsrc::resume::tests::the_recorded_real_history_file_parses pgsrc::resume::tests::a_malformed_history_line_is_an_error_not_a_skipped_line pgsrc::resume::tests::go_on_says_so_in_one_line "
PGSRC_LEGS=(
  "lib pgsrc::resume::tests:: base pgsrc"
)
