#!/usr/bin/env bash
# ci-run-block: integration-pgsrc slot lost (pg17 + pg18 + pg19, blocking)
# SLOT LOST
#
# (7b) The lost-slot engine proof of the pg-parity inventory's row 11 (tests/pgsrc_slot.rs's
# `pgsrc_slot_lost_stops_cleanly`), same three pins and the same require-by-name gate as (7). A slot
# the server has killed must be a CLEAN STOP that names the gone position, and never a rebuild: this
# row makes PostgreSQL kill the slot for real rather than simulating the row that says so. The leg
# puts `max_slot_wal_keep_size` on the SERVER (ALTER SYSTEM + pg_catalog.pg_reload_conf, waited for on
# a fresh session, because the setting is a sighup one (server-wide, applied by the reload without a
# restart) and no session-level route carries it —
# tests/pgsrc_metrics.rs records the two refusals), writes WAL past the slot's `restart_lsn` on both
# sides of giving it a resume position (pg_replication_slot_advance, so there IS a position to lose),
# and issues the CHECKPOINT that recycles that WAL — the statement PostgreSQL's own CreateCheckPoint()
# invalidates slots from (src/backend/access/transam/xlog.c calls
# InvalidateObsoleteReplicationSlots(RS_INVAL_WAL_REMOVED, …) where it decides which segments to
# delete), so the trigger is the server's code path and nothing here sleeps or hopes. Then the row is
# read two ways: the server's own columns (wal_status lost or unreserved — the view's word for a slot
# that is no longer usable, since 17, 18 and 19 have no boolean column for the loss — with
# invalidation_reason = wal_removed and confirmed_flush_lsn still printed) and this module's
# (Slot::resume_verdict -> ResumeVerdict::Lost, whose line names the slot, the cause, the position and
# the operator's play). The witness reads pg_catalog itself, so the verdict is judged against what the
# server printed and not against the same read that produced it. Beside it the other
# shape of a lost slot, the one with no row at all — dropped, so no position to name and the same
# stop (ResumeVerdict::Gone). Both leave Metrics::full_rebuilds where they found it, with the control
# that the counter does move when a build is recorded: no engine runs in this binary, so without that
# control "0" would only say an untouched atomic was never touched.
#
# WHY ITS OWN LEG FILE, when (7) is the same test binary. This leg bounds WAL retention for the whole
# SERVER, which is the one thing in the slot suite that can invalidate a slot another test is holding:
# reserved WAL is counted against the server's position, so the WAL this leg writes and the checkpoint
# it forces decide the fate of every slot on the box. One file per leg means its own invocation of the
# binary, which means no other test of this binary — nor of any other leg, since the legs of this job
# run one after another — is streaming while the bound is on. The three tests of the file also take
# turns on the server with a process-local lock, for the runs that invoke the binary some other way
# (a whole-binary run, an --exact list that names all three). And because a bound left standing by a
# process that died mid-leg would still be a red belonging to whoever runs next, the leg arms a
# guard whose Drop takes the bound off on every exit path, asserts the server reads its default back,
# and prints what it could not do rather than failing silently if it cannot.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is new rather than moved:
# scripts/ci-pgsrc-legs.sh sources this file for the generic leg step of integration-pgsrc, and
# scripts/ci-cells.sh + scripts/named-flakes-check.sh read these lines for the map's rows and this
# gate's names. Field format: the header of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=slot-lost
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_slot -- --color never --exact pgsrc_slot_lost_stops_cleanly "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_slot pgsrc_slot_lost_stops_cleanly pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_slot.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
