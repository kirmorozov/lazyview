#!/usr/bin/env bash
# ci-run-block: integration-pgsrc build-vs-truncate leg (pg17 + pg18 + pg19, blocking)
# BUILD HELD AGAINST A MID-BUILD TRUNCATE
#
# (25) #856, live: the first build read held open across a `TRUNCATE` of the table it is reading.
# The bug was a whole-view ask that never reached the version being built — the build read the
# source at its exported snapshot, the source was emptied while it read, and the swap installed the
# rows its snapshot had. The lib tests of `src/engine/stream.rs` pin the routing over hand-built
# slots; what only a server answers is the fact underneath them, and this leg walks it: the build's
# `BuildRead` really does keep reading its three pre-`TRUNCATE` rows while another session commits
# an INSERT (so pgoutput has described the relation — a `Truncate` record never describes one), a
# `TRUNCATE`, and a post-`TRUNCATE` INSERT; the source now has one row while the built content has
# the three; `PgReader` from the slot's `consistent_point` delivers `PgItem::Truncate` whose OIDs
# the reader names as that very table (so the routing is the NAMED one, not the unnamed safe side);
# the plan's own rendered whole-view read, run at the current state, is what the owed sweep
# restores — the one row. Then the engine's answer over a slot holding just that build:
# `postgres_truncate_mark` sets its `dirty.all` and pins its `since` at the record's position, and
# never sets `dirty.rebuild` (S3e's ruling: a TRUNCATE is a refresh). Before the mark the build
# owes nothing at all, which is the bug's other half: nothing else ever asked.
#
# Why the leg is in-crate (`mod live` of `src/engine/stream.rs`) and not a `tests/*.rs` file: the
# function it must call, `Engine::postgres_truncate_mark`, is private to the engine, and the slot
# state it routes over (`Slot`, `Version`, `Next`) is private to `crate::engine` — the same shape
# as the `pgsrc::catalog::live::` rows below, for the same reason (the harness is `crate::livetest`,
# the skip/strict shapes of `tests/common/pg.rs`).
#
# The publication is created `WITH (publish = 'insert,update,delete,truncate')`: `pubtruncate` is a
# pre-flight fact (`src/pgsrc/preflight.rs`), and without it the server sends no `Truncate` record
# at all — a case `13-truncate-record.sh` and `13c-publication-decides-truncate.sh` pin.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=build-truncate-vs-swap
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --test-threads=1 --exact --nocapture engine::stream::live::a_truncate_during_a_build_reaches_the_build_and_its_whole_read_restores_the_source "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "lib engine::stream::live:: pgsrc"
)
