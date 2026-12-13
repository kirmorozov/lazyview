#!/usr/bin/env bash
# ci-run-block: integration-pgsrc first build on an exported snapshot (pg17 + pg18 + pg19, blocking)
# FIRST BUILD ON AN EXPORTED SNAPSHOT
#
# (22) The exported-snapshot first build (tests/pgsrc_build.rs, PR S3b of the PostgreSQL source,
# #57): the same three pins as the rows above, the same require-by-name gate. The rows before this
# one prove the slot and the stream and the read each on its own; this is the moment the first
# build actually stands on, where all three meet in one build:
#
#   CREATE_REPLICATION_SLOT ... LOGICAL pgoutput (SNAPSHOT 'export', FAILOVER true)
#     -> SET TRANSACTION SNAPSHOT            (on a plain session, at REPEATABLE READ)
#     -> the build read                      (the plan's SELECT, rendered by the PostgreSQL
#                                             dialect and labelled with the view's own column
#                                             names, in the target module's text-form GUCs)
#     -> STREAM from the slot's consistent_point
#
# Each leg drives that sequence against a live server, and what it checks is the part a lib test
# holding hand-built bytes cannot: that the snapshot the walsender exported is readable at all
# (the create is a walsender-only command, and the protocol retires the snapshot at that
# connection's NEXT command, so the session that exported it sits idle and alive while the plain
# sessions read — pin 1 of the plan), that a write committed behind the snapshot is invisible to
# the read and then arrives on the stream that starts at the slot, that the resume cursor equals
# the server's own slot position, that the slot is failover-ready and persistent on a session that
# never touched the exporter, that every identifier shape the requote must carry (double quote,
# backtick, space, reserved word, upper and mixed case, non-ASCII) round-trips through the live
# server with the result labels equal to the layout's column names, that an unaliased expression
# item takes the layout's name, that every nullable column arrives as NULL through the target's own
# codec, and that the read session carries exactly the text forms the target's cell_value decodes.
# All six need a PostgreSQL SOURCE, so all six are legs of pgsrc alone: a group cell has no source
# to create a slot on, and there each would only print a SKIP for the guard of #285 to turn red.
# REQUIRE_PG=1 + STRICT=pgsrc_ + grep by name, so a skip of any one of them is a failure.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=export-snapshot
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_build -- --color never --exact pgsrc_build_export_snapshot_read_sees_the_slot_point_and_the_stream_covers_the_rest pgsrc_build_resume_cursor_equals_the_slot_position pgsrc_build_read_labels_every_identifier_shape_the_live_server_holds pgsrc_build_unaliased_expression_item_takes_the_layout_name pgsrc_build_nullable_columns_arrive_as_nulls pgsrc_build_read_runs_the_session_forms_the_codec_decodes "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_build pgsrc_build_ pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_build.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
