#!/usr/bin/env bash
# ci-run-block: integration-pgsrc copy-set flag verdict (pg17 + pg18 + pg19, blocking)
# COPY-SET FLAG VERDICT
#
# (12) The S4f copy-set flag verdict (tests/pgsrc_flags.rs), same three pins and same
# require-by-name gate: the SourceCaps the copy set answers for this flavor
# (src/source/postgres/mod.rs) are checked against what the server says, both sides of it.
# The catalog test asks pg_catalog (is GTID a property of this source, is two-phase off because
# the slot was created without the option, can the cursor be purged away) and pins the three
# MySQL-quirk flags false from the server's own answers; the stream test decodes the pgoutput
# records pgsrc::stream delivered and asserts each flag as what the server did (a generated
# column arrives in the image or it does not, the old image comes as a full image or it does
# not, a cascade arrives as rows of its own, a DDL arrives as no record). Every flag is an
# equality between the copy set's answer and the server's, so a flag quietly flipped fails this
# leg on the first pin rather than shipping green -- the vacuous-flag class of bug the #57 audit
# exists to catch. Objects are named per run and dropped before the asserts, so a failure leaves
# nothing on the shared servers.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=flags
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_flags -- --color never --exact pgsrc_flags_the_catalog_answers_for_the_copy_set_flags pgsrc_flags_the_decoded_stream_answers_for_the_copy_set_flags "
PGSRC_UNITS="pgsrc"
PGSRC_PATHS=(tests/pgsrc_flags.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
