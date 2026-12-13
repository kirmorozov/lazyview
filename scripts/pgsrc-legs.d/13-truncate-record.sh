#!/usr/bin/env bash
# ci-run-block: integration-pgsrc truncate record + publish list (pg17 + pg18 + pg19, blocking)
# TRUNCATE RECORD
#
# (9b) The S3e TRUNCATE record, on both sides of the publication's `publish` list. The record is
# the whole of what the server says about a TRUNCATE, so this is the proof of what the engine's
# routing has to work from: `TRUNCATE a, b` is ONE record naming BOTH relations with the same OIDs
# their rows were attributed to, and every one of them a relation the reader resolves against
# pg_catalog -- the numbers Engine::on_postgres_truncate marks views on, and the reason an unnamed
# one costs a conservative mark. The other half is the publication that omits `truncate`: no record
# at all, while the stream around it keeps working -- the silence the connect pre-flight refuses
# (pgsrc::preflight::check_publication, upstream since #668).
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=truncation
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_items -- --color never --exact pgsrc_items_hears_no_truncate_when_the_publication_does_not_publish_it "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_items pgsrc_items_hears_no_truncate_when_the_publication_does_not_publish_it pgsrc"
)
