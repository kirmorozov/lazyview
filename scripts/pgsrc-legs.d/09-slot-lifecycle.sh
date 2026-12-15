#!/usr/bin/env bash
# ci-run-block: integration-pgsrc slot lifecycle (pg17 + pg18 + pg19, blocking)
# SLOT LIFECYCLE
#
# (7) The S2c slot lifecycle (tests/pgsrc_slot.rs), same three pins and same require-by-name gate.
# The transport leg proves a slot streams and releases WAL; this one proves the slot itself, over
# the ordinary (non-walsender) session the engine will use for it: the name LAZYVIEW_INSTANCE_ID
# sanitizes to is stored by the server verbatim (pg_create_logical_replication_slot takes the name
# as text and folds nothing where CREATE_REPLICATION_SLOT folds an identifier to lowercase, so
# verbatim storage of an already-lowercase name is the only spelling under which both paths mean
# ONE slot), a slot this module creates reports failover = true in pg_replication_slots (the
# owner's HA fold of 2026-12-03: a slot without the flag is lost on a promotion and the column is
# the only evidence there is), the position the server gives at creation survives
# cursor_text/parse_cursor, current() sees the slot while it exists and nothing after drop(), and
# drop() is idempotent so a half-finished run cleans up after itself. The second test makes the
# failover assertion about the slot the WALSENDER command makes -- (SNAPSHOT 'nothing', FAILOVER
# true) -- and checks the text lazyview prints for an operator's slot that lacks the flag is the
# replication protocol's own ALTER_REPLICATION_SLOT ... (FAILOVER true) on a replication
# connection, never a write to pg_replication_slots, which is a view. Three more legs make the
# KIND check live: a PHYSICAL slot, a LOGICAL slot of another plugin (test_decoding), and a
# logical pgoutput slot of another DATABASE, each wearing a name this run made, is refused at
# current()'s own read with one clear error that names the slot and what lazyview needs (LOGICAL,
# pgoutput, this database) and promises we touch nothing; each leg then re-reads that same name as
# ours -- created, read and dropped by our own calls -- once the foreign row is gone, that row
# removed by a raw pg_drop_replication_slot and never by the product, which must refuse such a row
# rather than drop it. The three are separate tests because on main every one of these reads
# returned Ok, so each leg's expect_err is its own red. One further leg proves the safety line of
# the drop itself: Slot::drop of a foreign row of our name (a PHYSICAL slot, then a LOGICAL
# test_decoding slot) returns the refusal AND leaves that row in place -- it reads through
# current(), so the check runs before pg_drop_replication_slot, and the row is read back RAW (the
# product refuses it) to show it survived. This is the most safety-relevant behaviour of the module:
# dropping another tool's slot destroys that tool's stream, and on main the drop removed it.
# Objects are named per run and
# dropped before the asserts, so a failure leaves no slot behind retaining WAL on the shared
# servers. The two tests of the suite that need no server are the six names under
# pgsrc::slot::tests:: of the "postgres source code" leg; the drift test there pins the copy-set
# grammar to the slot parser.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=slot
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_slot -- --color never --exact pgsrc_slot_lifecycle_create_current_drop pgsrc_slot_is_created_failover_ready pgsrc_slot_refuses_physical_slot_of_our_name pgsrc_slot_refuses_other_plugin_slot_of_our_name pgsrc_slot_refuses_slot_of_another_database pgsrc_slot_drop_refuses_a_foreign_slot_and_leaves_it "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_slot pgsrc_slot_lifecycle_create_current_drop pgsrc"
  "pgsrc_slot pgsrc_slot_is_created_failover_ready pgsrc"
  "pgsrc_slot pgsrc_slot_refuses_physical_slot_of_our_name pgsrc"
  "pgsrc_slot pgsrc_slot_refuses_other_plugin_slot_of_our_name pgsrc"
  "pgsrc_slot pgsrc_slot_refuses_slot_of_another_database pgsrc"
  "pgsrc_slot pgsrc_slot_drop_refuses_a_foreign_slot_and_leaves_it pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_slot.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
