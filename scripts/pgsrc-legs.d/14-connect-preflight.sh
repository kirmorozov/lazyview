#!/usr/bin/env bash
# ci-run-block: integration-pgsrc connect preflight (pg17 + pg18 + pg19, blocking)
# CONNECT PREFLIGHT
#
# (10) The S2e connect preflight (tests/pgsrc_preflight.rs), same three pins, same
# require-by-name gate. The module's five probes are catalog SQL, and until this leg only the lib
# tests proved their WORDS; this runs the probes themselves against the live server, so the server
# is what proves the SQL. The positive half: a correctly configured source passes all five, and it
# runs as a role that is no superuser and does hold REPLICATION (the harness's own lv is a
# superuser, which would answer every role probe), with the headroom numbers the report carries
# read back against pg_settings. The refusal half, each with the ONE line and the statement the DBA
# pastes: a role that may not read a slot, a publication that is not there, one that omits delete,
# one that omits TRUNCATE (the operator's own deviation, created with WITH (publish =
# 'insert,update,delete'): a TRUNCATE of a table it publishes never reaches the stream, so that view
# would sit on rows the source emptied and call itself fresh, which is why it is refused rather than
# warned about -- the "truncate record + publish list" leg reads that silence on these same servers),
# one that does not cover a planned table, one that publishes a partition tree by its root, one
# that publishes a table with a row filter and one with a column list, and a planned table whose
# relreplident cannot carry the key (DEFAULT with no primary key, and NOTHING). Two halves only a
# live catalog can answer. The twin pair: ONE publication publishing the SAME table name in two
# schemas, one entry with a row filter and the other whole (and the same pair for a column list) --
# each planned table is answered from its own pg_publication_rel entry, so a name-twin's filter
# neither leaks onto it nor is missed on it. And the search_path: a schema of empty copies of
# pg_settings, pg_roles, pg_auth_members, pg_publication*, pg_class and pg_namespace placed AHEAD
# of pg_catalog changes no probe's answer, because every probe names pg_catalog -- a probe that read
# the path instead would find no rows and refuse a source that is configured correctly. wal_level
# is n.a. live, with its reason: every PostgreSQL service of docker-compose.test.yml boots
# -c wal_level=logical (the leg asserts what its own server answers, so the premise cannot rot
# quietly), and wal_level is a postmaster setting -- a real refusal would cost a restart the
# harness must never take. The refusal is therefore the unit test on the probe's answer,
# preflight_needs_logical_wal, which pins both platform wordings (postgresql.conf, and the RDS
# parameter group and reboot); faking the setting through search_path is not part of the proof,
# since it pinned the words against a value no server ever had. Objects are named per run and
# dropped before the asserts.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=preflight
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_preflight -- --color never --exact pgsrc_preflight_probes_pass_and_refuse_on_a_real_server pgsrc_preflight_plans_the_tables_a_view_names "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_preflight pgsrc_preflight_probes_pass_and_refuse_on_a_real_server pgsrc"
  "pgsrc_preflight pgsrc_preflight_plans_the_tables_a_view_names pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_preflight.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
