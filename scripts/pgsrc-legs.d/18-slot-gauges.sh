#!/usr/bin/env bash
# ci-run-block: integration-pgsrc slot gauges + the keep_size warning (pg17 + pg18 + pg19, blocking)
# SLOT GAUGES + THE KEEP_SIZE WARNING
#
# (11) The S2i slot gauges (tests/pgsrc_metrics.rs), same three pins, same require-by-name gate.
# This is the row between the walsender session and /metrics: the flush pass (crate::engine::flush)
# publishes what PgReader::observe_slot returns and health/prometheus renders exactly that, so what
# only a live server can answer is whether those two numbers are the SERVER's numbers. The first
# test acks a commit and reads the slot back: confirmed_flush_lsn becomes the reader's flush_lsn,
# no more and no less (the position a restart really resumes from), and the gap it publishes sits
# where the server's own pg_current_wal_flush_lsn puts it — then a burst the consumer does NOT ack
# moves the server while the resume point stands, so the published gap grows by the burst and the
# session is caught holding the batch for its consumer (Pending). The second test bounds the SERVER
# its own run boots with max_slot_wal_keep_size: `ALTER SYSTEM SET max_slot_wal_keep_size = '<n>kB'`
# plus `SELECT pg_catalog.pg_reload_conf()`, with `ALTER SYSTEM RESET` plus a reload both at the
# leg's start (a clean slate whatever an earlier run left standing, since a bound left on a shared
# box makes every later slot on it invalidatable) and the moment the measurement is over, before
# anything else can fail. It is a server setting because it is no session setting, which the live
# servers showed twice: the startup packet's `options` (the route `pgsrc_items` uses for
# `wal_sender_timeout`) answers `FATAL: parameter "max_slot_wal_keep_size" cannot be changed now`,
# and `ALTER DATABASE ... SET` answers the same words as an `ERROR 55P02`. And it is a server
# setting because that is the only place it counts: PostgreSQL invalidates a slot whose reserved WAL
# passes the bound from the process that recycles WAL, which reads the server's own value (-1 on the
# grid), so a bound only this leg's sessions could see would measure a warning the server never had
# a reason to make true. The reader turns what pg_settings prints — a bare number with the scale in
# its own column — into bytes at connect, and the crossing of that bound is ONE WARN, whatever
# number of flushes measured it; the leg proves the warning without racing an invalidation and
# without a checkpoint. REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip cannot be green;
# objects are named per run and dropped before the asserts. The scripted half of S2i needs no
# server and runs by name in the "postgres source code" leg (the two slot rules and the stream
# test) and the "walsender loop" leg (the two positions the walsender shares).
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=metrics
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_metrics -- --color never --exact pgsrc_metrics_publishes_the_slots_positions_for_the_gauges pgsrc_metrics_warns_once_when_the_slot_crosses_max_slot_wal_keep_size "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_metrics pgsrc_metrics_publishes_the_slots_positions_for_the_gauges pgsrc"
  "pgsrc_metrics pgsrc_metrics_warns_once_when_the_slot_crosses_max_slot_wal_keep_size pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_metrics.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
