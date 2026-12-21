#!/usr/bin/env bash
# ci-run-block: integration-pgsrc resume guard identity live leg (pg17 + pg18 + pg19, blocking)
# RESUME GUARD IDENTITY LIVE LEG
#
# (H3) The server-identity half of the resume guard (issue #57, PR H3), against a server that is
# running. The lib truth table of src/pgsrc/resume.rs pins what `verdict` decides from the facts it
# is handed; every one of those facts there comes from a string this crate wrote, so this leg asks a
# real server for them: `IDENTIFY_SYSTEM` and `TIMELINE_HISTORY` over a `replication=database`
# session opened by `pgsrc::resume::server_facts` — the transport's own path, the walsender client
# and the source-floor refusal included — and then checks each answer against a SECOND, ordinary
# SQL reading of the same thing from the same server: `systemid` against `pg_control_system()`
# (the number H2's readiness reads and the number H1 writes into the cursor's carried field must be
# one number, or the guard compares a fact no second source confirms), `timeline` against the
# timeline prefix of `pg_walfile_name(pg_current_wal_lsn())`, and `xlogpos` bracketed by two
# `pg_current_wal_flush_lsn()` readings around the session: the flush end is the end `IDENTIFY_SYSTEM`
# answers with (`GetFlushRecPtr()`, PostgreSQL's `IdentifySystem`) and it only moves forward, so an
# answer outside that bracket is not this server's position. The write end `pg_current_wal_lsn()`
# prints is no bound for it — WAL waits written-but-unflushed until `wal_writer_flush_after` bytes
# accumulate or `wal_writer_delay` passes — and the leg drives such a tail (one uncommitted writer
# transaction, the server's own two ends as the loop's condition) before it opens the session, so the
# bracket is checked with the two ends apart instead of only where they happen to agree (#867). The
# second leg drives the verdict on those live
# facts: the identity the server just printed goes on, one digit changed in it stops naming both
# clusters and the rebuild-once way out, a saved timeline above the server's stops with no branch
# point to name, and a cursor carrying no identity stops naming the row that has to save one
# (`_lazyview_status.binlog_cursor`, the column `meta::postgres::save_position_sql` writes). A stream's
# own cursor carries all three facts now: every position a stream persists is rendered by
# `resume::ClusterIdentity::cursor_text` as `system_identifier:database:timeline=N`, from the
# `IDENTIFY_SYSTEM` its own session answered at connect (`pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor`
# pins that text against a live server), so the branch rule has a real cursor to judge. What a single
# server still cannot do is produce a second timeline.
#
# What this leg deliberately does NOT do is promote anything: the pair that can sits behind the compose
# `pg-ha` profile and belongs to scripts/pgsrc-legs.d/23-failover-promote.sh and
# 23d-failover-resume-gate.sh, which start it themselves. The
# multi-entry history file the branch rule needs is pinned in the lib truth table from bytes
# recorded off a real promoted pg17.12 (two real promotes, recorded offline once outside the repo;
# the fixture's provenance — image, version, sha256 — is in the test's doc comment). What is
# provable here is that the two commands are spoken on a real session, that their answers are the
# server's own, and that the read creates nothing: the slot and publication names are per-run probes
# that are never created, and the leg asserts afterwards that no slot by the probe name exists — a
# guard that quietly started creating state it does not own turns this red.
#
# REQUIRE_PG=1 (what the runner exports for a bound major) so a missing server fails, STRICT=pgsrc_
# so a SKIP fails, and the by-name grep beside the runner's count gate. Both tests need a
# PostgreSQL SOURCE, so both are legs of pgsrc alone: a group cell has no source to open a
# replication session on, and there each would only print a SKIP for the guard of #285 to turn red.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=resume-identity
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_resume -- --color never --exact pgsrc_resume_identity_read_back_from_a_real_server pgsrc_resume_verdict_against_the_server_that_answered "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_resume pgsrc_resume_ pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_resume.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
