#!/usr/bin/env bash
# ci-run-block: integration "integration tests (shard <shard>)"
#
# What this file is: the run: body of ONE step of .github/workflows/ci.yml, kept as a script. That
# step is job `integration`, step "integration tests (shard <shard>)" -- the cells' shard-D catch-all
# (every tests/*.rs the other shards do not own), with shard B's supervisor-off filter and shard D's
# two per-flavor proofs in the same body. The step runs `scripts/ci-shard-d.sh`; the matrix values the
# body reads arrive as env entries (the table below), so the workflow keeps a run: line with no
# interpolation in it at all.
#
# Why the body is not inline (the 21 000-character CI bug): GitHub parses a run: block that contains
# an interpolation as ONE expression, and an expression has a length cap (quoted 21 000; every byte of
# the block counts, comments included). Past the cap the whole workflow file fails to parse, so NO job
# of the run starts and there is no failing step to read -- the only symptom was a 422 "Exceeded max
# expression length" from ci-selected-label.yml (#689, 2026-12-10; #482 hit the same wall, and
# .github/workflows/ci.yml's step said so in a comment of its own). This block sat at 18 406
# characters as GitHub parses them (20 865 raw) with 10 interpolations: the next row added to its
# filter list was the cliff. Prose was moved out of it twice already (#482, #689) to buy room for
# commands that never left -- so the commands live here now, where the cap cannot be reached from this
# step again, and the step keeps a pointer.
#
# The env the step gives this script (job `integration`, that step's env: plus the job's and the
# workflow's, all exported by Actions):
#   LV_MATRIX_RUN         matrix.run        a | b | c | d: which shard's binaries this cell runs.
#                                           Empty is refused by the guard below: it would mean a
#                                           silently empty, green shard.
#   LV_MATRIX_GROUP       matrix.group      the group's name: the gate's --label and the two
#                                           "filtered with no flavor to prove it" warnings.
#   LV_MATRIX_SHARD       matrix.shard      the shard's letter: the gate's --label.
#   LV_MATRIX_SUPERVISOR  matrix.supervisor "off" on the supervisor-off cells (that is D2's trigger),
#                                           empty everywhere else (LAZYVIEW_SUPERVISOR, the harness's
#                                           own switch, is set by the step from the same value).
#   GROUP_DSNS            this cell's LAZYVIEW_TEST_DSNS: every server of the group, the "label=dsn"
#                         form (built by the step above the servers; tests/common/mod.rs reads it).
#   SERVERS               matrix.servers: the group's flavor:port list (the job's env). The per-flavor
#                         loops below run one binary against ONE flavor at a time.
#   LV_TEST_LOGS          where every suite log is teed, so the job's skip guard step judges each one
#                         (the workflow's env).
#   LAZYVIEW_TEST_STRICT and the other LAZYVIEW_TEST_* switches of that step (strict targets_/
#                         visibility_, the GLOBAL-mutation permissions, the engine account) are the
#                         step's env too; they stay in ci.yml where a reader of the matrix sees them.
#
# The readers of a CI step read this file with it. The `# ci-run-block:` marker above is how they find
# it: scripts/ci-cells.sh counts the binary invocations below as that step's, so the map's rule "the
# workflow runs exactly the binaries the legs say" still sees shard D's per-flavor ddl run (its
# self-test case 3a pins exactly that), and scripts/named-flakes-check.sh runs its workflow extractor
# over this file, so the test names asserted below stay checked -- the `^test <name> ... ok$` gates,
# the lv_shard_d_proof <binary> <test> pair, the --skip/--exact filters and the scope they read them
# in (its self-test proves both sides, on a fixture script). Move or rename that marker line and both
# readers go blind to this scope, which is exactly what their self-tests fail on.
#
# Shell: Actions runs a run: block as `bash -e {0}` -- errexit on, pipefail off, unset variables
# legal. The body below WAS such a block, so this script sets exactly that and nothing more: errexit.
# (Not set -u: the body reads optional envs the way a run: block does. Not pipefail: the body's own
# `set +o pipefail` and its ${PIPESTATUS[0]} gates stay as they were, so the runner's status, never
# tee's, is what scripts/chaos-gate.sh and the proof greps judge.)
#
# Locally, from a checkout whose ci-bins/ holds the binaries and whose group is up:
#   LV_MATRIX_RUN=d LV_MATRIX_GROUP=mysql LV_MATRIX_SHARD=D LV_MATRIX_SUPERVISOR= \
#   SERVERS="mysql80:33080" GROUP_DSNS="mysql80=mysql://lv:lv@127.0.0.1:33080/lvtest" \
#   LV_TEST_LOGS=tmp/out/ci-test-logs scripts/ci-shard-d.sh
set -e

# The shard must be named: an empty LV_MATRIX_RUN would ask scripts/ci-cells.sh for the binaries of
# shard "", which it refuses as an unknown shard. Refusing it here says what is missing (the step's
# env entry) instead of leaving a cell that ran no suite to be explained by its red.
[ -n "$LV_MATRIX_RUN" ] \
  || { echo "::error::LV_MATRIX_RUN is empty: the step of .github/workflows/ci.yml whose run: body this script is must pass matrix.run in as an env entry"; exit 1; }

export LAZYVIEW_TEST_DSNS="$GROUP_DSNS"
# (why ddl runs per flavor, and where indexes' reds are declared: the paragraph above the step in
#  .github/workflows/ci.yml.)
# Plain assignments, so a failing script stops the step (bash -e) instead of leaving an empty,
# green shard.
shard_suites=$(scripts/ci-cells.sh --binaries "$LV_MATRIX_RUN")
skip_args=$(scripts/ci-cells.sh --skips)
read -ra names <<<"$shard_suites"
read -ra cell_skips <<<"$skip_args"
[ ${#names[@]} -gt 0 ] && [ ${#cell_skips[@]} -gt 0 ] \
  || { echo "::error::scripts/ci-cells.sh named no suite for shard $LV_MATRIX_RUN or no --skip list"; exit 1; }
set +o pipefail
mkdir -p "$LV_TEST_LOGS"
# (C3 + D1: why each of shard D's three server-decided SKIPs is filtered this way, and
#  where each is proved, is the paragraph above the step in .github/workflows/ci.yml.
#  That paragraph sits in the workflow and not here because #482 moved it out of the run:
#  block, the step used to be one GitHub expression with a length cap; the commands moved
#  out the same way in the same spirit, and the prose stayed where it already was.)
LV_DDL_SKIP_FILTER=""; lv_ddl_run=""; lv_ddl_skip=""
LV_LIFECYCLE_FILTER=""; lv_lc_run=""; lv_lc_skip=""
if [ "$LV_MATRIX_RUN" = d ]; then
  for s in $SERVERS; do
    f=${s%%:*}
    case "$f" in
      mariadb*)
        ver=$(docker compose exec -T "$f" sh -c 'exec "$(command -v mariadb || command -v mysql)" --protocol=TCP -h127.0.0.1 -ulv -plv -NB -e "SELECT VERSION()"')
        major=$(printf '%s' "$ver" | grep -oE '^[0-9]+')
        minor=$(printf '%s' "$ver" | sed -E 's/^[0-9]+\.//' | grep -oE '^[0-9]+')
        if [ -z "$major" ] || [ -z "$minor" ]; then
          # An unparsable version counts as >= 11.4: the way round that cannot hide a
          # failure, since leaving generated columns out of the row image is a server
          # behaviour that does not come back in a later major. It never happens on the
          # pinned images (11.4.13-, 11.8.3-, 12.3.3-, 13.0.1-, 13.1.1-, 13.2.0-MariaDB-*),
          # and if one day it does this line says why.
          echo "$f: VERSION()=\"$ver\" is not major.minor: treated as MariaDB >= 11.4 (#7)"; ge=1
        elif [ "$major" -gt 11 ] || { [ "$major" -eq 11 ] && [ "$minor" -ge 4 ]; }; then
          ge=1
        else
          ge=0
        fi
        if [ "$ge" = 1 ]; then
          lv_ddl_skip="$lv_ddl_skip $s"
          echo "$f $ver: MariaDB >= 11.4 leaves STORED generated columns out of WRITE_ROWS (#7): ddl_generated_and_invisible_columns_mid_table is filtered for this flavor alone, in its own invocation (lv_shard_d_ddl prints that run, the filter, and the flavors that run the test for real)"
        else
          lv_ddl_run="$lv_ddl_run $s"
          echo "$f $ver: decodes generated columns in the row image: ddl_generated_and_invisible_columns_mid_table runs for real"
        fi
        # gtid_mode is the MySQL family's variable, and both D1 tests
        # (lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid and
        # lifecycle_one_slow_small_save_never_prices_the_set_out_of_the_row) exempt MariaDB
        # from their gtid_mode gate in their own source (tests/lifecycle.rs:2428 and :2824,
        # `if !maria`): MariaDB's GTIDs are server-local seq_no/domain_id and neither
        # scenario asks about gtid_mode, so every MariaDB flavor takes both tests.
        lv_lc_run="$lv_lc_run $s"
        ;;
      *)
        # MySQL and Percona put generated columns in the row image, so the test's subject
        # is a server behaviour this flavor does not have: it runs for real here.
        lv_ddl_run="$lv_ddl_run $s"
        echo "$f: not MariaDB: generated columns are in the row image, ddl_generated_and_invisible_columns_mid_table runs for real"
        # D1: two lifecycle tests have a GTID set as their subject, so on a server that
        # assigns no GTIDs each can only print SKIP -- both gate on gtid_mode != ON, the
        # same predicate in the same shape:
        #   lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid grows a GTID set
        #     and asks the server to resume by it (tests/lifecycle.rs:2428-2438; "ERROR 1781:
        #     @@SESSION.GTID_NEXT cannot be set ... when @@GLOBAL.GTID_MODE = OFF" makes the
        #     injector's set impossible, and a fabricated set cannot answer the resume
        #     question);
        #   lifecycle_one_slow_small_save_never_prices_the_set_out_of_the_row (#743) grows
        #     the server's set while a small save is held, then checks the set the row owes
        #     is not priced out (tests/lifecycle.rs:2824-2834): with no GTIDs there is no set
        #     to grow and none for the row to owe.
        # CI's own compose pins mysql80 and percona84 without --gtid-mode=ON, so this is
        # exactly those two flavors of the mysql group. The probe is the tests' own
        # predicate, read from the server, so a flavor that starts or stops assigning GTIDs
        # moves between the two lists by itself, for both tests at once.
        gtid=$(docker compose exec -T "$f" sh -c 'exec "$(command -v mariadb || command -v mysql)" --protocol=TCP -h127.0.0.1 -ulv -plv -NB -e "SELECT @@GLOBAL.gtid_mode"')
        if [ "$gtid" = ON ]; then
          lv_lc_run="$lv_lc_run $s"
          echo "$f: gtid_mode=ON: lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid and lifecycle_one_slow_small_save_never_prices_the_set_out_of_the_row run for real"
        else
          lv_lc_skip="$lv_lc_skip $s"
          echo "$f: gtid_mode=$gtid: the server assigns no GTIDs, so both D1 scenarios (resume by GTID, slow small save) are filtered for this flavor; each runs for real against this group's gtid_mode=ON flavors (the proof loop after the gate)"
        fi
        ;;
    esac
  done
  LV_DDL_SKIP_FILTER="--skip ddl_generated_and_invisible_columns_mid_table"
  # Both D1 tests in one filter: one probe decides them, and lv_shard_d_proof reads the
  # filter only for "was anything filtered", so each test's proof call takes the same value.
  [ -n "$lv_lc_skip" ] && LV_LIFECYCLE_FILTER="--skip lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid --skip lifecycle_one_slow_small_save_never_prices_the_set_out_of_the_row"
  # Every cell that filters one of these has a flavor in the group that can pass it, so the
  # proof loops below run it there. A group where NO flavor can pass a filtered test would
  # leave the read to another cell; say so loudly rather than let the filter sit unproven.
  [ -n "$lv_ddl_skip" ] && [ -z "$lv_ddl_run" ] \
    && echo "::warning title=ddl STORED columns filtered with no flavor to prove it::no flavor of $LV_MATRIX_GROUP decodes generated columns in the row image: ddl_generated_and_invisible_columns_mid_table must be read in a cell that has one (the mysql group's shard D, mariadb106/mariadb1011)"
  [ -n "$LV_LIFECYCLE_FILTER" ] && [ -z "$lv_lc_run" ] \
    && echo "::warning title=GTID tests filtered with no flavor to prove them::no flavor of $LV_MATRIX_GROUP runs with gtid_mode=ON: lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid and lifecycle_one_slow_small_save_never_prices_the_set_out_of_the_row must be read in a cell that has one (the mysql group's gtid_mode=ON flavors, every MariaDB flavor)"
fi
# D2: the supervisor-off cell runs the engine with LAZYVIEW_SUPERVISOR=off, and TWO tests of
# the regressions binary have a DETACHED retry as their subject -- the list below is the one
# place their names are written, as the binary's --list prints them:
#   catchup::reg_one_lag_retry_per_target_at_a_time (#391) -- at most one lag retry of a
#     target is in flight at a time, which is the concurrent flush race it pins;
#   catchup::reg_retry_in_flight_lets_the_flush_sleep (#405) -- a retry that IS in flight
#     (its lag entry claimed, its write held at the target's gate) must not pin the flush
#     loop's wake deadline.
# With the supervisor off, retry_lag runs the retry inside the flush itself: nothing is
# detached, so no claim is ever in flight to hold and no claimed entry's stale retry_at can
# keep the loop awake -- neither subject exists on this path. Both tests say so in their own
# source and stand down only after proving what off mode DOES owe
# (tests/regressions/catchup.rs: each test's LAZYVIEW_SUPERVISOR=off leg opens its gates,
# verifies the retry still lands every target exact, and only then calls ctx.skip). The cell
# cannot run either by definition, so both are filtered here for the whole cell -- one
# --skip per entry of the list, by its last segment (libtest's --skip is a substring
# match) -- and both run for real in every supervisor-on cell's shard B: latest-lts, mysql,
# mariadb, advisory, all four running the regressions binary with the supervisor at its
# default. Where that is quoted: the sibling in
# tmp/out/lv-worker-skipguard-285/inventory.md, and the #405 test in the latest-lts shard B
# cell of run 49360711065, whose log holds its `... ok` line. The checks after the run make
# the filter prove itself: it must filter at least one test out of this cell's suites, AND
# every name of this list must still be a test of the regressions binary. The first check
# alone cannot tell two live names from one live name and one renamed, which is exactly how
# #767 went red: the cell printed a SKIP the filter did not remove, and the gate read the
# other test's single `filtered out` as the filter being honest.
# D2 also takes the three chains:: tests (#1136): their subject is ONE live round that refreshes
# an upstream view and the chained view reading it together (refresh_all_live), which places
# the downstream read beside the upstream's write. With the supervisor off a flush refreshes one
# view at a time (the sequential path), so that overlap cannot be placed and each test calls
# ctx.skip (tests/regressions/chains.rs). They are filtered here by the same --skip and proved by
# the same two checks, and run for real in every supervisor-on cell's shard B, where the two red
# ones are declared in tests/integration-known-red.txt (scoped to those cells).
tests=(catchup::reg_one_lag_retry_per_target_at_a_time catchup::reg_retry_in_flight_lets_the_flush_sleep
  chains::reg_chain_reads_no_keyless_unit_mid_write chains::reg_chain_reads_a_keyed_upsert_whole
  chains::reg_chain_reads_no_replaced_key_mid_write)
LV_CATCHUP_FILTER=""
if [ "$LV_MATRIX_SUPERVISOR" = off ]; then
  echo "supervisor off: no detached retry can be in flight (retry_lag runs the retry inside the flush), so neither catchup test has its subject (tests/regressions/catchup.rs, each test's LAZYVIEW_SUPERVISOR=off leg); both filtered for this cell, both run for real in the supervisor-on cells' shard B"
  echo "supervisor off: a flush refreshes one view at a time, so the chains tests cannot place a chained read beside its upstream's write (tests/regressions/chains.rs); the three are filtered for this cell and run for real in the supervisor-on cells' shard B"
  for t in "${tests[@]}"; do LV_CATCHUP_FILTER="$LV_CATCHUP_FILTER --skip ${t##*::}"; done
fi
# A1+A3+C1 (lv-super ack msg_5131fdd5110c, #424): three tests of the catch-all print SKIP in
# every group cell because this cell has no PostgreSQL source and no soak opt-in -- and the
# cell is not their subject, so they are filtered here by test NAME (not by binary: the
# soak binary also holds soak_workload_is_deterministic and the catch-all must keep taking
# every other test of these files, including one added tomorrow, which then skips visibly
# and turns this job red instead of vanishing). Where each one runs for real, log-quoted in
# tmp/out/lv-worker-skipguard-285/inventory.md:
#   soak_smoke_30m                         -> runs for real: soak-pr (job "soak smoke (5
#                                            minutes)", step "soak smoke (5 minutes)"), and
#                                            soak.yml's nightly `soak-smoke` leg (#327)
#   soak_source_pause                      -> runs for real: soak-pr, step "soak source pause",
#                                            on the job's own server, which it stops and starts
#   soak_long                              -> runs for real: not in CI at all by design,
#                                            it is the local release gate
#                                            scripts/soak.sh long (GitHub Actions have time
#                                            limits); tracking issue #424 owns that gap.
#                                            This filter removes a printed SKIP, not
#                                            coverage: no CI job ran it before either.
#   pgsrc_replication_decodes_..._delete   -> runs for real: integration-pgsrc, steps that
#                                            run the pgsrc_replication binary with
#                                            --exact on that test over pg17..pg19
#   pgsrc_transport_streams_a_commit_...   -> runs for real: integration-pgsrc, the step
#                                            "transport stream + ack": that binary,
#                                            --exact on this test, pg17..pg19, with the
#                                            same require-by-name grep gate as the smoke
#   pgsrc_transport_streams_a_transaction..-> runs for real: integration-pgsrc, the step
#   _whole_with_beats_between_commits          "transaction boundaries + heartbeat": that
#                                            binary, --exact on this test, pg17..pg19, the
#                                            same gate (S2g: the xid off the Begin record,
#                                            the Begin/Commit pair, the idle-session beats)
#   pgsrc_slot_lifecycle_create_current_.. -> runs for real: integration-pgsrc, the step
#   pgsrc_slot_is_created_failover_ready       "slot lifecycle (pg17 + pg18 + pg19,
#                                            blocking)": that binary, --exact on these two,
#                                            the same gate; a cell has no PostgreSQL
#                                            SOURCE to create a slot on, so each would only
#                                            print a SKIP (S2c, #57)
#   pgsrc_items_streams_whole_transactions..-> runs for real: integration-pgsrc, the step
#   _with_descriptions_and_acks                  "items + descriptions + ack (pg17 + pg18
#                                            + pg19, blocking)": that binary, --exact on
#                                            this test, the same gate; a cell has no
#                                            PostgreSQL SOURCE to describe a relation from
#                                            or to ack a slot on (S2g, #57)
#   pgsrc_preflight_probes_pass_and_refuse -> runs for real: integration-pgsrc, the step
#                                            "connect preflight (pg17 + pg18 + pg19,
#                                            blocking)": that binary, --exact on this test,
#                                            the same gate; a cell has no PostgreSQL
#                                            SOURCE to read a catalog from, so it would only
#                                            print a SKIP (S2e, #57)
#   pgsrc_reader_streams_postgres_items_th..-> runs for real: integration-pgsrc, the step
#   _rough_the_generic_arm                         "generic arm + position (pg17 + pg18 +
#                                            pg19, blocking)": that binary, --exact on this
#                                            test, the same gate; same reason — a cell has
#                                            no source to open a second walsender on and
#                                            nothing to compare a persisted position
#                                            against (S2g, #57)
#   pgsrc_ddl_check_finds_a_changed_defini..-> runs for real: integration-pgsrc, the step
#   tion_and_a_lost_one_on_a_live_server         "catalog re-check (pg17 + pg18 + pg19,
#                                            blocking)": that binary, this one by name, the
#                                            same gate; a cell has no PostgreSQL SOURCE to
#                                            hold a slot open through an ALTER TABLE and a
#                                            DROP TABLE and answer right from its real
#                                            pg_attribute (the flush's statement COUNT is
#                                            proved by a statement-log seam in the lib
#                                            tests, never by counting commits in a
#                                            statistics view — S3d, #57)
#   pgsrc_items_a_truncate_arrives_only_..  -> runs for real: integration-pgsrc, the step
#   _from_a_publication_that_publishes_it          "the publication decides a TRUNCATE (pg17
#                                            + pg18 + pg19, blocking)": that binary, --exact
#                                            on this test, the same gate; a cell has no
#                                            PostgreSQL SOURCE to publish a table from, so
#                                            it would only print a SKIP (#668's follow-up:
#                                            the publication's publish list, not the caps
#                                            flag, decides whether the Truncate message
#                                            arrives, and the pre-flight refuses the silence)
#   pgsrc_fence_committed_transactions_are..-> runs for real: integration-pgsrc, the step
#   _exact_and_a_held_open_one_is_not_yet        "the xid fence (pg17 + pg18 + pg19,
#   pgsrc_fence_a_session_that_cannot_be_ask..   blocking)": that binary, --exact on these
#                                            two, the same gate; a cell has no PostgreSQL
#                                            SOURCE to hold a transaction open against or
#                                            to kill a session on (S3a, #57)
#   pgsrc_cursor_lsn_text_is_the_...       -> runs for real: integration-pgsrc, the step
#   pgsrc_cursor_orders_as_the_...             "cursor grammar live (pg17 + pg18 +
#   pgsrc_cursor_carried_identity_...          pg19, blocking)": that binary, --exact on
#                                            these three, the same gate; a cell has no
#                                            PostgreSQL SOURCE whose pg_lsn output and
#                                            operators to read, so each would only print
#                                            a SKIP (H1, #57, the failover plan)
#   pgsrc_source_select_* (seven cases)     -> runs for real: integration-pgsrc, the step
#                                            "build read of a PostgreSQL source (pg17 +
#                                            pg18 + pg19, blocking)": that binary, --exact
#                                            on these seven, the same gate; a cell has no
#                                            PostgreSQL SOURCE to run a plan read against,
#                                            so each would only print a SKIP (S3b, #57)
#   pgsrc_decoded_row_reads_every_type_fam..-> runs for real: integration-pgsrc, the step
#   ily_the_server_prints                        "row decode, one column per type family
#                                            (pg17 + pg18 + pg19, blocking)": that binary, --exact on
#                                            this test, the same gate; a cell has no PostgreSQL source
#                                            to print the text this leg decodes — pgoutput sends
#                                            every value through the type's output function, so the
#                                            ground truth is the server's own rendering (S2h, #57)
#   m3_connection_crash_mid_flush,           -> run for real: the run:"chaos" cells and
#   m1_kill_with_a_mysql_and_a_postgresql_..     the postgres-target job (strict rec_)
# (the list above is now scripts/ci-cells.sh --skips, printed here for the log: both
#  chaos_recovery kills are legs of that binary, so the cells lose them by the same rule
#  that loses soak_long -- m3 needs this cell's absence of a daemon, m1 its absence of a
#  PostgreSQL target; scripts/ci-cells.sh --self-test fails if either stops being skipped)
echo "cell skips: ${cell_skips[*]}"
scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv "${names[@]}" -- \
  --test-threads=1 --color never "${cell_skips[@]}" \
  $LV_LIFECYCLE_FILTER $LV_CATCHUP_FILTER \
  2>&1 | tee integration-tests.log "$LV_TEST_LOGS/integration-tests.log"
scripts/chaos-gate.sh --status "${PIPESTATUS[0]}" --label "$LV_MATRIX_GROUP group shard $LV_MATRIX_SHARD integration" \
  integration-tests.log tests/integration-known-red.txt
# ---- shard D's per-flavor ddl run (lv-super's defect-4 ruling, msg_5606ac298ef6) ----
# One invocation of the ddl binary per flavor of the group, one DSN each (the form the
# chaos cells already use), because that is the only way a libtest --skip can be narrowed
# to the exact flavors that cannot serve the test: in the group-wide invocation above a
# --skip speaks for every DSN of the run, so a mixed group (latest-lts is mysql97 +
# percona97 + mariadb123) would lose the test on flavors that can pass it.
#   a flavor that decodes generated columns in the row image  -> whole binary, no filter,
#     and its log must hold `... ok` for ddl_generated_and_invisible_columns_mid_table;
#   a MariaDB >= 11.4 (from VERSION(), the test's own predicate) -> the whole binary minus
#     that one test, and its log must hold `N filtered out` >= 1.
# So the loop is the filter and the proof at once: every flavor that can pass runs the test
# for real in this cell, the only flavor that loses it is named with its reason and the
# list of flavors that run it, and both shapes fail closed -- a renamed or deleted test
# takes the cell down in the unfiltered flavors (no `... ok` line) and in the filtered ones
# (nothing was filtered out). Every log is under $LV_TEST_LOGS, so the job's skip guard
# judges each flavor's run on its own.
if [ "$LV_MATRIX_RUN" = d ]; then
  lv_shard_d_ddl() {
    local s f log rc real=""
    for s in $lv_ddl_run; do real="$real ${s%%:*}"; done
    for s in $lv_ddl_run; do
      f=${s%%:*}; log="$LV_TEST_LOGS/ddl-$f.log"
      echo "$f: the whole ddl binary runs for real against $f alone (no filter)"
      LAZYVIEW_TEST_DSNS="$f=mysql://lv:lv@127.0.0.1:${s##*:}/lvtest" \
        scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv ddl -- \
          --test-threads=1 --color never 2>&1 | tee "$log"
      rc=${PIPESTATUS[0]}
      [ "$rc" = 0 ] || { echo "::error::the ddl binary failed against $f alone (rc $rc): see $log"; exit 1; }
      grep -q "^test ddl_generated_and_invisible_columns_mid_table \.\.\. ok\$" "$log" \
        || { echo "::error::ddl_generated_and_invisible_columns_mid_table did not run and pass against $f, which serves generated columns in the row image: renamed, deleted, or this server started skipping it"; exit 1; }
    done
    for s in $lv_ddl_skip; do
      f=${s%%:*}; log="$LV_TEST_LOGS/ddl-$f.log"
      echo "$f: MariaDB >= 11.4 leaves STORED generated columns out of WRITE_ROWS (issue #7), so this server cannot pass ddl_generated_and_invisible_columns_mid_table -- $LV_DDL_SKIP_FILTER applies to THIS flavor's invocation alone, and the test runs for real against${real:- <no flavor of this group>}"
      LAZYVIEW_TEST_DSNS="$f=mysql://lv:lv@127.0.0.1:${s##*:}/lvtest" \
        scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv ddl -- \
          --test-threads=1 --color never $LV_DDL_SKIP_FILTER 2>&1 | tee "$log"
      rc=${PIPESTATUS[0]}
      [ "$rc" = 0 ] || { echo "::error::the ddl binary failed against $f alone (rc $rc): see $log"; exit 1; }
      grep -qE 'test result: ok\. [0-9]+ passed; [0-9]+ failed; [0-9]+ ignored; [0-9]+ measured; [1-9][0-9]* filtered out' "$log" \
        || { echo "::error::$LV_DDL_SKIP_FILTER filtered nothing out of the ddl binary against $f: the test was renamed or deleted, so the filter is stale"; exit 1; }
    done
  }
  lv_shard_d_ddl
  lv_shard_d_proof() { # <binary> <test> <group-wide filter> <flavors that can pass>
    local bin=$1 test=$2 filt=$3 run=$4 s f log rc
    if [ -z "$filt" ]; then
      # nothing was filtered: the group-wide run above ran the test for every flavor of
      # this group, so it must have passed there -- a rename or a stray --skip would
      # otherwise leave the guard looking at a log where the test simply is not there.
      grep -q "^test $test \.\.\. ok\$" integration-tests.log \
        || { echo "::error::$test did not run and pass in the $bin binary of this group, and nothing filtered it"; exit 1; }
      return 0
    fi
    for s in $run; do
      f=${s%%:*}
      log="$LV_TEST_LOGS/$bin-$f-$test.log"
      echo "$f: $test runs for real against $f alone (no filter)"
      # --exact, so this run costs the one test it is proof of and not the whole suite;
      # the group-wide run above already ran the binary's other tests for this flavor.
      LAZYVIEW_TEST_DSNS="$f=mysql://lv:lv@127.0.0.1:${s##*:}/lvtest" \
        scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv "$bin" -- \
          --test-threads=1 --color never --exact "$test" 2>&1 | tee "$log"
      rc=${PIPESTATUS[0]}
      [ "$rc" = 0 ] || { echo "::error::the $bin binary failed against $f alone (rc $rc): see $log"; exit 1; }
      grep -q "^test $test \.\.\. ok\$" "$log" \
        || { echo "::error::$test did not run and pass against $f alone; this run is the proof the group-wide --skip $test relies on"; exit 1; }
    done
  }
  # D1's proofs, same shape and same reason for existing: a group-wide --skip, so the read
  # of each filtered test has to be a single-flavor run (--exact: the one test it proves),
  # one call per test so each gets its own log and its own `... ok` gate. The slow-save run
  # costs its own scenario time per gtid_mode=ON flavor (about 8 s for four flavors in the
  # group-wide run of main 920d01e5); the test asserts the 150 s hold bound never fired, so
  # that bound is spent only by a run that is about to fail.
  lv_shard_d_proof lifecycle lifecycle_saved_cursor_holds_the_whole_set_and_resumes_by_gtid \
    "$LV_LIFECYCLE_FILTER" "$lv_lc_run"
  lv_shard_d_proof lifecycle lifecycle_one_slow_small_save_never_prices_the_set_out_of_the_row \
    "$LV_LIFECYCLE_FILTER" "$lv_lc_run"
fi
# D2's own self-check, two gates because they prove different things:
#   `0 filtered out` in the run's summary means the filter matched nothing at all in this
#     cell's suites -- the same failure a renamed test causes in the cells that run it
#     unfiltered, caught here instead of quietly. It cannot see a HALF-stale filter, though:
#     one live name keeps the count above zero while the other test skips in front of the
#     job's guard (#767's red), so the second gate asks the binary itself, per name;
#   each name of D2's list must appear in the binary's `--list` -- the same seam
#     scripts/ci-run-binaries.sh's --check-slow-list uses for tests/slow-tier.txt. The list
#     carries the module the binary prints (`catchup::`), and the filter drops each entry by
#     its last segment, so this is the filter's own name read back off the binary: a renamed
#     or deleted test reds THIS cell on its own name, not on the other one's.
# Shard b only, because that is the shard whose binaries scripts/ci-cells.sh's SHARDS table
# gives this cell (b = regressions), and so the only cell where this filter filters anything;
# the listing is the binary's own inventory, so it costs no server time and runs no test.
if [ -n "$LV_CATCHUP_FILTER" ] && [ "$LV_MATRIX_RUN" = b ]; then
  grep -qE 'test result: ok\. [0-9]+ passed; [0-9]+ failed; [0-9]+ ignored; [0-9]+ measured; [1-9][0-9]* filtered out' \
    integration-tests.log \
    || { echo "::error::$LV_CATCHUP_FILTER filtered nothing out of this cell's suites: the tests D2 names were renamed or deleted, so the filter is stale"; exit 1; }
  # NOT under $LV_TEST_LOGS: the job's skip guard requires every log there to hold a
  # `test result:` line, and a listing is an inventory, not a run.
  scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv regressions -- --color never --list \
    > regressions-list.log 2>&1 \
    || { echo "::error::the regressions binary could not be listed for D2's filter check (rc $?): the filter cannot be judged against a binary that does not answer"; exit 1; }
  for t in "${tests[@]}"; do
    grep -qF "$t: test" regressions-list.log \
      || { echo "::error::$t is not a test of the regressions binary, and D2 still filters it (--skip ${t##*::}): it was renamed or deleted, so this cell no longer proves the thing it filters for -- fix the name in D2's list above"; exit 1; }
  done
fi
