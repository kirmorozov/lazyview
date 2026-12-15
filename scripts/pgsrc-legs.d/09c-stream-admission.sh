#!/usr/bin/env bash
# ci-run-block: integration-pgsrc stream admission (pg17 + pg18 + pg19, blocking)
# STREAM ADMISSION AND THE ACK
#
# (7c) The stream's own half of issue #57's slot contract (tests/pgsrc_stream.rs). A PostgreSQL
# stream that cannot resume from its saved cursor must be ONE CLEAN STOP — one line the operator can
# act on, the slot left exactly as it was, the views untouched, no rebuild — and never the two wrong
# answers: never a silent resume and never a rebuild of lazyview's own choosing. `src/pgsrc/slot.rs`'s
# lib tests pin the four verdicts and every sentence, because those are functions of a row and a
# number; what only a live server can falsify is what this row runs, so each leg reads the effect back
# out of pg_catalog rather than trusting the code that just produced it.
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
#     would be the worse bug; the proof it resumed is the next transaction arriving whole.
#   - `pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing`: the case the ack's ordering
#     exists for, on its far side. The save is durable, the process dies before the ack, so the slot's
#     confirmed_flush_lsn never moved and the WAL since is all still there. PostgreSQL restores a logical
#     stream at the GREATER of the position in START_REPLICATION and the slot's own point, so asking for
#     nothing re-reads (and the core re-applies) everything the views already have, while asking for the
#     saved cursor starts the stream where the views stop. The leg asserts the second: after the crash the
#     FIRST transaction the re-opened stream carries is the one committed during the outage, not the
#     transaction the views already have — with the catalog read on the way, because an un-acked slot is
#     exactly where that replay would have been invisible.
#   - `pgsrc_stream_an_unanswerable_batch_restarts_the_stream`: past fence::MAX_UNACKED no single
#     snapshot question answers for every transaction the stream delivered, so the honest verdict is
#     Unknown and the honest action is to re-open the stream rather than ack. The batch is filled with
#     that many transactions of the SERVER's own (one CALL of a procedure that COMMITs per row — a
#     client-side batch would be one transaction and one xid and would test nothing), and the leg proves
#     the refusal cost nothing: the save seam was never called, the slot's position did not move, and
#     re-opened at the position that was really saved (the slot's own point, since the refused flush
#     saved nothing) the stream delivers ALL of the batch again, each transaction once, position for
#     position the stream the flush had in hand.
#
#   - `pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving`: the engine drops `next_item`
#     when another arm of its select is ready first. Dropped while the catalog read of a Relation message
#     waits on a held lock, the next call still resolves the rows behind it.
#
# The first six hold Metrics::full_rebuilds where they found it, with the control that makes the zero mean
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
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_stream -- --color never --exact pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions pgsrc_stream_save_then_ack_never_acks_past_a_saved_position pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing pgsrc_stream_an_unanswerable_batch_restarts_the_stream pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_stream pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made pgsrc"
  "pgsrc_stream pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions pgsrc"
  "pgsrc_stream pgsrc_stream_save_then_ack_never_acks_past_a_saved_position pgsrc"
  "pgsrc_stream pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor pgsrc"
  "pgsrc_stream pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing pgsrc"
  "pgsrc_stream pgsrc_stream_an_unanswerable_batch_restarts_the_stream pgsrc"
  "pgsrc_stream pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_stream.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
