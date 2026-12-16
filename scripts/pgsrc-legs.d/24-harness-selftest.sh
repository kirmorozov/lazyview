#!/usr/bin/env bash
# ci-run-block: integration-pgsrc harness self-test (pg17 + pg18 + pg19, blocking)
# HARNESS SELF-TEST
#
# (24) The harness itself (tests/pgsrc_harness.rs, PR S5a of the PostgreSQL source, #57): the same
# three pins as the rows above, the same require-by-name gate. Every leg before this one drives a
# piece of `src/pgsrc/` against a live server; this one drives the thing those legs and PR S5b's
# five suites will stand on — `tests/common/pgsrc.rs`, the harness that hands a test a PostgreSQL
# SOURCE — and asks the SERVER whether each thing it promises is true. A harness that is wrong is
# not one red test, it is every later test agreeing with the wrongness, so nothing here is checked
# against the module's own constants:
#
#   the descriptor        — `SHOW wal_level`, `SHOW server_version`, `pg_type.typstorage` row by
#                           row, and a publication THIS test creates: four questions asked through
#                           statements the probe never uses, so `major`, `wal_level`, `has_toast`
#                           and `publication_truncate` are caught if they are a belief about the
#                           compose file or the flavor label instead of the server's answer. This is
#                           the "+1" the plan's S5a row asks for, and the enforcement of #57's
#                           acceptance that a capability, not a version, decides behaviour.
#   the full old image    — the schema holds exactly the neutral trio with exactly the columns the
#                           corpus writes, `pg_class.relreplident` is `f` for EVERY table the
#                           catalog lists (not for a list this file wrote), and the publication
#                           covers the trio per `pg_publication_tables`. The identity is what makes
#                           a `U`/`D` record carry the old row (D2.6), so a table left at `d` would
#                           leave every later suite reading a stream that cannot answer for its own
#                           deletions. The same leg pins the two spellings of the trio together:
#                           every column the PostgreSQL corpus writes has to be in
#                           `benchwork::ddl`'s MySQL text too, because "neutral trio" on both sides
#                           is the one thing that lets ONE view set mean the same query twice.
#   the slot              — `pg_catalog.pg_replication_slots` says the fixture's slot exists, is
#                           LOGICAL, is pgoutput, belongs to THIS database, and is not active; its
#                           name is `slot_name` of the run's instance id, never a name the harness
#                           invented; and after teardown the row is gone. A leaked slot pins WAL on
#                           a server the whole grid shares, which is a failure the next run pays for
#                           and no assertion in the tree would otherwise see.
#   the clean schema      — rows first (an empty leftover is easy to leave), then four counts in
#                           four namespaces: no `pg_namespace` row, no `pg_class` row, no
#                           `pg_publication` row, no `pg_replication_slots` row.
#   the corpus            — `run_batches` over the trio, once per PostgreSQL entry through
#                           `scenario_pg` (so this leg is also the proof that the entry point runs
#                           its case per entry and names the flavor when it fails), and the judge is
#                           the server: `count(*)` of each table against the generator's own
#                           bookkeeping, cascade rows included. That equality is what pins the two
#                           `ON DELETE CASCADE`s — the cascade rows are exactly the ones a generator
#                           that forgets them gets wrong — and the orphan check under it is the same
#                           claim from the side the stream carries.
#   the oracle            — the oracle view is created inside the fixture's schema and read from
#                           there, then compared with what the same rows group to in Rust: the read
#                           PR S5b's suites are built on ("the oracle is read from PG itself, so no
#                           cross-engine type-map noise"), proved with no engine in sight so a later
#                           red can only be about the views.
#   the failed case       — the sentence this file makes about itself, tested: a case that PANICS —
#                           the only shape a red leg has, since an assert is a `panic!` — still leaves
#                           the server with no schema, no relation, no publication and no slot. The
#                           case runs inside `pgsrc::with_fixture`, which copied the three names out
#                           before the case began and drops them whatever the case did, then resumes
#                           the panic; this row asserts BOTH halves, that the panic arrives with the
#                           test's own message and that nothing of the case survives it. It is the
#                           row that makes the paragraph below a fact rather than an intention, and
#                           PR S5b's five suites are built on the same entry point.
#
# All seven need a PostgreSQL SOURCE, so all seven are legs of `pgsrc` alone: a group cell has no source
# to create a slot on, and there each would only print a SKIP for the guard of #285 to turn red.
# REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip of any one of them is a failure. Objects are
# named per run (`lvt_<tag>_<6>`, `lvpub_<tag>_<6>`, and the slot of `slot_name`), so two legs on one
# shared server never collide; and they are taken away by `pgsrc::with_fixture` around the case rather
# than by each test after its asserts, which is what keeps a FAILURE from leaving a schema, a
# publication or a WAL-pinning slot behind on those shared servers (the row above is the proof).
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=harness-selftest
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_harness -- --color never --exact pgsrc_harness_descriptor_matches_the_server pgsrc_harness_trio_carries_the_full_old_image pgsrc_harness_slot_is_created_and_dropped pgsrc_harness_teardown_leaves_the_schema_clean pgsrc_harness_run_batches_writes_the_neutral_trio pgsrc_harness_oracle_view_reads_the_trio pgsrc_harness_a_failed_case_leaves_nothing_behind "
PGSRC_UNITS="pgsrc"
PGSRC_PATHS=(tests/pgsrc_harness.rs tests/common/pgsrc.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
