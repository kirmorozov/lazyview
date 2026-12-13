#!/usr/bin/env bash
# ci-run-block: integration-pgsrc failover readiness verdict (pg17 + pg18 + pg19, blocking)
# FAILOVER READINESS
#
# (13) The H2 failover readiness verdict (tests/pgsrc_ha.rs), same three pins and same
# require-by-name gate. The slot leg proves a lazyview-made slot carries the flag; this one proves
# the VERDICT -- what lazyview tells an operator about a slot it does not own. On a read-only
# session of its own it reads a slot the fixture made WITHOUT the flag as degraded, and the
# recreate statement printed in that verdict's fixes is cut out of the text and executed verbatim:
# the printed fix must be a real statement, because the test runs it, and the same server then
# reads `failover: ready`. The read-only rule is the server's, and the leg checks that it holds
# rather than assuming it: every verdict's session carries default_transaction_read_only = on from
# its startup packet, reports both read-only GUCs as on, and is refused an INSERT into the leg's
# own table -- the operator's writable session is accepted for the same INSERT, so the refusal is
# the session and not the table -- while the verdict answers anyway. No pg_stat_database counting
# and no settle windows (2026-12-11 ruling, after a first pass pinned committed-transaction counts
# and a probe found a session's establishment is charged differently by shape; a count depends on
# session setup, on the major and on the statistics timer, so a leg that asserts one has to be
# calibrated against a measurement): the leg waits only for conditions whose value it knows, such
# as the GUC its own fixture just wrote. The live shapes the fixtures can only imitate: the primary
# renders synced false even beside a real physical slot (docs 17 §52.19, recorded never gated), the
# physical row's null columns are read with try_get, with the slot-sync GUC empty the printed fix
# carries the whole §2 pair, the standby's half included, and the printed CREATE PUBLICATION is run
# (its placeholder filled by the leg) for a name that needs quoting, which the server then holds
# under exactly that name. Objects are named per run, the one ALTER SYSTEM fixture is RESET, and
# the slots, the publications, the table and the leg's own database are dropped before the asserts.
#
# One row of the PostgreSQL-as-source matrix. The step this file replaces is gone from
# .github/workflows/ci.yml: scripts/ci-pgsrc-legs.sh sources this file for the generic
# leg step of integration-pgsrc, and scripts/ci-cells.sh + scripts/named-flakes-check.sh
# read these lines for the map's rows and this gate's names. Field format: the header
# of scripts/ci-pgsrc-legs.sh.
PGSRC_LEG=ready
PGSRC_MAJORS=(pg17 pg18 pg19)
PGSRC_STRICT=pgsrc_
PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv pgsrc_ha -- --color never --exact pgsrc_ha_readiness_prints_the_real_statement "
PGSRC_UNITS="pgsrc"
PGSRC_LEGS=(
  "pgsrc_ha pgsrc_ha_readiness_prints_the_real_statement pgsrc"
)
PGSRC_PATHS=(tests/pgsrc_ha.rs)
PGSRC_PATH_UNITS="base lts pgsrc"
