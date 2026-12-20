#!/usr/bin/env bash
# ci-run-block: integration-pgsrc slot re-open (55006 is transient; pg17 + pg18 + pg19, blocking)
# SLOT RE-OPEN
#
# (4b) The re-open a reconnect makes on a live server, per source major. The server lets go of a
# logical replication slot a moment AFTER the walsender that held it was stopped, so the next
# `START_REPLICATION` for that slot can meet `replication slot "…" is active` (SQLSTATE 55006). The
# leg forces that state instead of waiting for it: one session holds the slot, a second stream is
# opened at once, and the refusal is judged twice — `transport::is_transient` must call it a retry
# (a permanent verdict there stops the engine over a race the server settles by itself), and the
# retry must work: the holder closes, the stream is re-opened immediately and carries the commit
# after it. The map rule of the transport row (05-transport-ack.sh) covers this file; the leg adds
# no rule of its own.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=slot-reopen
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_transport -- --color never --exact pgsrc_transport_reopens_a_slot_the_server_still_holds_active "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_transport pgsrc_transport_reopens_a_slot_the_server_still_holds_active pgsrc"
)
