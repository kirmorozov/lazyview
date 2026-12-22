#!/usr/bin/env bash
# ci-run-block: integration-pgsrc throttled bytes (the socket counter moves mid-message; pg17 + pg18 + pg19, blocking)
# THROTTLED BYTES
#
# (4c) The liveness counter, on the wire, per source major. The reader answers in whole messages and
# a message is visible only when its last byte has arrived, so at that level a server that is slowly
# sending one large record and a server that has died look identical: silence. The session therefore
# counts what its socket reads, below the framing, and the leg arranges exactly the state that
# counter exists for: a TCP middleman between this process and the real server forwards everything
# except one data record of a real INSERT -- header plus 512 bytes, the rest held -- and the leg
# asserts that the counter advanced by the bytes that crossed while the record itself did not
# arrive, then that releasing those bytes completes the message and the consumer reads it. The proxy
# is in-test (no toxiproxy service on this job); the session, the slot and the pgoutput bytes are the
# real ones. The map rule of the transport row (05-transport-ack.sh) covers this file; the leg adds
# no rule of its own.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=throttled-bytes
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_transport -- --color never --exact pgsrc_transport_moves_the_byte_counter_inside_one_large_record "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_transport pgsrc_transport_moves_the_byte_counter_inside_one_large_record pgsrc"
)
