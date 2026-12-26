#!/usr/bin/env bash
# ci-run-block: integration-pgsrc engine-built metadata store and lock (pg17 + pg18 + pg19, blocking)
# META ENGINE STORE AND LOCK
#
# (M1b of #57) The connection the engine builds for a postgres:// metadata endpoint and the
# leadership lock it opens there, live: src/engine/meta_live.rs, the in-crate legs of the lib
# binary, because the engine's connect and lock seams are private to it. The first leg runs the
# setup run's DDL through the engine-built connection (the schema the DSN names is created, the
# operations run's check refuses before and passes after) and every accessor of src/meta.rs through
# it; the second opens two instances' locks the way Engine::start does: the second stands by while
# the first holds the advisory lock, takes it over at the next epoch once the first stops, and the
# lock is free once it stops too. REQUIRE_PG=1 + the skip refusal + the grep gate: a skip cannot be
# green.
#
# One row of the PostgreSQL-as-source matrix. scripts/ci-pgsrc-legs.sh sources this file for the
# generic leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header of
# scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=meta-engine
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_SKIP_REFUSE=1
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --test-threads=1 --exact --nocapture engine::meta_live::pgsrc_meta_engine_store_creates_its_schema_and_round_trips_every_accessor engine::meta_live::pgsrc_meta_engine_lock_waits_for_the_holder_and_takes_over "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "lib engine::meta_live:: pgsrc"
)
