#!/usr/bin/env bash
# ci-run-block: integration-pgsrc stream admission (pg17 + pg18 + pg19, blocking)
# STREAM ADMISSION AND THE ACK
#
# (7c) The stream's own half of issue #57's slot contract (tests/pgsrc_stream.rs). A PostgreSQL
# stream that cannot resume from its saved cursor must be ONE CLEAN STOP — one line the operator can
# act on, the slot left exactly as it was, the views untouched, no rebuild — and never the two wrong
# answers: never a silent resume and never a rebuild of lazyview's own choosing. `src/pgsrc/slot.rs`'s
# lib tests pin the verdicts (five, since a row that reports no flush position became one of them) and
# every sentence, because those are functions of a row and a number; what only a live server can
# falsify is what this row runs, so each leg reads the effect back out of pg_catalog rather than
# trusting the code that just produced it. The reader asks the two gates in
# `PgReader::connect` in one fixed order — `resume::verdict` on the cluster the saved cursor names,
# then `slot::admission` on the row — both before `START_REPLICATION`, one function and one call site
# each: the identity check runs in front of the slot check, so the two can never disagree about what a
# saved position means. That order is why the two legs below ask the product's own `slot::admission`
# about the same row and position FIRST and pin that it answered `Usable` — the stop they assert cannot
# be the slot gate's doing, and a stream resumed on another cluster's position is exactly what the
# identity gate alone stands between.
#
#   - `pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made`: a saved cursor and no row of
#     our name. The half that needs the server is the second assert — before S3c this reader CREATED the
#     slot it could not find, and a slot made now starts at the server's CURRENT point, so every change
#     between it and the saved cursor is skipped while the views keep the hole and `ready` says fresh. A
#     refusal that leaves a row behind in pg_replication_slots is that bug wearing a success, so the leg
#     asks the server whether one appeared.
#   - `pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions`: the fourth verdict,
#     the one no column shows. The row is there, ours, and every server column calls it healthy; its
#     confirmed_flush_lsn is simply AHEAD of the saved cursor. The trigger is the operator's own
#     statement (pg_catalog.pg_replication_slot_advance to pg_current_wal_lsn) over WAL that really has
#     the skipped transactions in it, so the leg proves both halves of the danger: is_lost is false for
#     the row a resume would silently shorten, and the refusal names BOTH positions, because the distance
#     between them is what the operator has to judge. Same row at its own position DOES resume, so the
#     stop is about the gap and not about the slot.
#   - `pgsrc_stream_save_then_ack_never_acks_past_a_saved_position`: the ordering the whole design rests
#     on, measured where it can only be measured — the server's confirmed_flush_lsn, which the server
#     sets from the status update the ack sends. A durable save that FAILS leaves that column exactly
#     where it was (an ack ahead of the meta store would discard the WAL the restart needs, and the gap
#     would be permanent with the saved cursor as the only witness); a save that succeeds lands it on
#     exactly the position the save covered and no further.
#   - `pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor`: the negative case. The same gate
#     that stops the three above must not stop an ordinary kill and restart on the same slot, or the fix
#     would be the worse bug; the proof it resumed is the next transaction arriving whole. Since the save
#     side gained the cluster identity it also states WHAT a restart returns to: the leg persists a
#     position through the reader's own `cursor_at`, reads that text back with `resume::saved`, asks
#     `resume::verdict` on the server's own `IDENTIFY_SYSTEM` answer, and re-opens on exactly that claim —
#     so save side and check side cannot each agree with their own fixture and disagree with each other.
#   - `pgsrc_stream_a_cursor_naming_another_cluster_stops_and_touches_nothing`: the half the slot row
#     CANNOT see, which is why the identity gate is not an extra. A cursor whose `[g=…]` names another
#     `system_identifier` is refused while the same slot row answers `Usable` — asserted through the
#     product's own `slot::admission`, so the stop cannot be the slot gate's doing. A base backup, a
#     restored snapshot or a DSN that quietly reaches another container keeps the slot's name and its
#     confirmed_flush_lsn while none of the WAL behind the saved position exists, and resuming on that
#     row is a stream that starts at the slot's point and leaves views that report themselves fresh. The
#     line names BOTH digit strings, and the row is read back unmoved: same positions, no active pid.
#   - `pgsrc_stream_a_cursor_without_an_identity_stops_and_names_the_row_that_saves_it`: every status row
#     written before a stream carried the field, and every row a human edited. The position is real and
#     its cluster is unknown, so it is a stop — but a different line from the one above: nothing said
#     here, we did, so the line names `_lazyview_status.binlog_cursor`, the column that has to save one.
#   - `pgsrc_stream_an_older_cursor_without_a_timeline_resumes`: the line between a guard and a wall. A
#     cursor with the cluster id and the database and NO timeline is every row written before this field
#     existed; refusing those would stop every existing deployment on an upgrade for no safety at all —
#     the identity HAS been compared, and the branch rule simply has no timeline to judge. So it resumes,
#     and the first position this run saves carries the timeline the session answered, which is the fact
#     the next restart's branch rule can judge.
#   - `pgsrc_stream_a_slot_dropped_and_recreated_stops_and_names_both_positions`: the same verdict as the
#     `pg_replication_slot_advance` leg above, reached the way a slot is really lost and made again —
#     drop, recreate, commit NOTHING in between. Nothing has to happen for the danger to be real: the
#     create answers its consistent point and the row prints it as confirmed_flush_lsn the moment the
#     statement returns (measured on pg17.12: `0/30D1840`), which is the fact the four "NULL for a fresh
#     slot" comments in `src/pgsrc/slot.rs` used to get wrong, and why a missing flush position is now a
#     stop of its own rather than `Usable`.
#   - `pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing`: the case the ack's ordering
#     exists for, on its far side. The save is durable, the process dies before the ack, so the slot's
#     confirmed_flush_lsn never moved and the WAL since is all still there. PostgreSQL restores a logical
#     stream at the GREATER of the position in START_REPLICATION and the slot's own point, so asking for
#     nothing re-reads (and the core re-applies) everything the views already have, while asking for the
#     saved cursor starts the stream where the views stop. The leg asserts the second: after the crash the
#     FIRST transaction the re-opened stream carries is the one committed during the outage, not the
#     transaction the views already have — with the catalog read on the way, because an un-acked slot is
#     exactly where that replay would have been invisible.
#   - `pgsrc_stream_a_long_backlog_passes_without_a_restart`: three times fence::MAX_UNPROVEN
#     transactions of the SERVER's own (one CALL of a procedure that COMMITs per row) were committed while
#     no reader was connected, and the consumer flushes less often than the batch fills. Every row arrives
#     once, in order, no flush asks for a restart, and the slot is never ahead of the saved cursor.
#   - `pgsrc_stream_a_flush_held_open_does_not_stop_the_reader`: the same number of transactions arrives
#     while a save waits on a row lock. The batch fills and never passes its bound, nothing is acked until
#     the save returned, and then exactly what was saved.
#   - `pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving`: the engine drops `next_item`
#     when another arm of its select is ready first. Dropped while the catalog read of a Relation message
#     waits on a held lock, the next call still resolves the rows behind it.
#
# The legs about a refused or repeated start hold Metrics::full_rebuilds where they found it, with the control that makes the zero mean
# something (no engine runs in this binary, so without the control "0" would only say an untouched
# atomic was never touched). REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip is never green;
# every leg names its slot, table and publication from a per-run random instance id and drops its own
# slot before its asserts, so a red leg leaves nothing retaining WAL on the shared server — and unlike
# (7b) this row never bounds the server's WAL, so it can invalidate nothing another leg is holding.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is new rather than moved:
# scripts/ci-pgsrc-legs.sh sources this file for the generic leg step of integration-pgsrc, and
# scripts/ci-cells.sh + scripts/named-flakes-check.sh read these lines for the map's rows and this
# gate's names. Field format: the header of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=stream-admission
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_stream -- --color never --exact pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions pgsrc_stream_a_cursor_naming_another_cluster_stops_and_touches_nothing pgsrc_stream_a_cursor_without_an_identity_stops_and_names_the_row_that_saves_it pgsrc_stream_an_older_cursor_without_a_timeline_resumes pgsrc_stream_a_slot_dropped_and_recreated_stops_and_names_both_positions pgsrc_stream_save_then_ack_never_acks_past_a_saved_position pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing pgsrc_stream_a_long_backlog_passes_without_a_restart pgsrc_stream_a_flush_held_open_does_not_stop_the_reader pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_stream pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made pgsrc"
  "pgsrc_stream pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions pgsrc"
  "pgsrc_stream pgsrc_stream_a_cursor_naming_another_cluster_stops_and_touches_nothing pgsrc"
  "pgsrc_stream pgsrc_stream_a_cursor_without_an_identity_stops_and_names_the_row_that_saves_it pgsrc"
  "pgsrc_stream pgsrc_stream_an_older_cursor_without_a_timeline_resumes pgsrc"
  "pgsrc_stream pgsrc_stream_a_slot_dropped_and_recreated_stops_and_names_both_positions pgsrc"
  "pgsrc_stream pgsrc_stream_save_then_ack_never_acks_past_a_saved_position pgsrc"
  "pgsrc_stream pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor pgsrc"
  "pgsrc_stream pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing pgsrc"
  "pgsrc_stream pgsrc_stream_a_long_backlog_passes_without_a_restart pgsrc"
  "pgsrc_stream pgsrc_stream_a_flush_held_open_does_not_stop_the_reader pgsrc"
  "pgsrc_stream pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_stream.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
