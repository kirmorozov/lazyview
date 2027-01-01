#!/usr/bin/env bash
# What CI runs, and where every test runs: the ONE definition (owner 2026-12-01: a pull request's own
# run covers what its diff touches; no full runs by default). The `scope` job of
# .github/workflows/ci.yml asks it which jobs and integration cells a run gets, the landing gate asks
# it which checks a diff needs, and `lint` / `build-tests` run its self-test.
#
#   scripts/ci-cells.sh --select [PATH...]      the units the paths select (args, or one path per line on stdin)
#   scripts/ci-cells.sh --cells UNIT...         the `integration` matrix (compact JSON) of those units
#   scripts/ci-cells.sh --blocking-dsns         the blocking MySQL-family DSNs used by the Makefile fallback
#   scripts/ci-cells.sh --jobs UNIT...          the check names those units run on a ready pull request
#   scripts/ci-cells.sh --names JOB...          the workflow `name:` of those job ids, from ci.yml or
#                                               soak.yml (for a check no unit set names on a PR)
#   scripts/ci-cells.sh --soak30-names          the check names of the 30-minute smoke (its own matrix;
#                                               NEVER one a pull request runs, so never from --jobs)
#   scripts/ci-cells.sh --nightly-jobs          the job ids of soak.yml, the graph nightly.yml calls
#                                               (soak-smoke, its `soak-proved` guard #717, and the two
#                                               advisory legs): the jobs the map knows are NOT in ci.yml,
#                                               so rule 6 refuses any of them there -- which is what keeps
#                                               the guard from being swapped for a same-named stub
#   scripts/ci-cells.sh --required BASE HEAD    the blocking check names a ready PR with that diff must pass
#   scripts/ci-cells.sh --scope                 (the scope job) GITHUB_OUTPUT lines, from EVENT, DRAFT,
#                                               LABELS and PUSH_PATHS in the environment and files on stdin
#   scripts/ci-cells.sh --binaries RUN          the suites a cell shard runs (RUN: a b c d excl chaos)
#   scripts/ci-cells.sh --bin-groups            the test-binary archives build-tests packs: "<group>\t<suites>"
#                                               (one per job group; each job downloads test-bins-<group>)
#   scripts/ci-cells.sh --suite-map MANIFEST    the logical-to-physical map: "<suite>\t<exe>\t<prefix>\t<groups>"
#                                               (two-column legacy manifests are accepted; prefix/groups use "-")
#   scripts/ci-cells.sh --skips                 the cells' --skip args: the tests another job runs
#   scripts/ci-cells.sh --explain [BASE HEAD]   units -> check names -> test binaries -> flavors, per event;
#                                               with a diff, how each of its paths routes
#   scripts/ci-cells.sh --self-test [MANIFEST]  fails on a gap (see self_test below); with the build-tests
#                                               manifest it also lists every test and finds its job
#   scripts/ci-cells.sh --self-test-manifest MANIFEST  binary-listing checks only; lint runs the full static half
#
# THE UNITS (what a path selects; a run is the union over its paths):
#   none    prose only: lint, `unit tests` and `golden plans` report, nothing is built
#   base    build test binaries, unit tests, golden plans, lint, helm, deny, features, library shape
#           (every code change). `library shape` is the same cargo runs with --no-default-features, the shape
#           lazy-wire-fire builds when it takes this crate as a git dependency (Cargo.toml's
#           `default = ["service"]`): every job above passes the default features, so it is the one
#           place a shared module reaching into a service module fails
#   lts     the latest-LTS group cells A-E (mysql97 percona97 mariadb123), fast tier. A PR's tier, and
#           part of `full` too: main, the nightly and a ci:full run run it (lv-super 2026-12-06)
#   slow    the slow tier (tests/slow-tier.txt) in the lts cells
#   groups  every blocking flavor: the mysql and mariadb group cells A-E, slow tier included (replaces
#           lts, whose three flavors these cells cover with every test). ONLY groups replaces it: full
#           keeps the latest-LTS cells, which is why the groups side asks has_unit and not has
#   supoff  the supervisor-off cells A-D (mariadb1011, LAZYVIEW_SUPERVISOR=off) + its chaos cell
#   chaos2  the chaos binary on mysql84 + mariadb1011 in one cell
#   chaos   the chaos binary on every blocking flavor, in bounded cells of at most two flavors
#   soak    the bounded 5-minute soak, mysql84 and mariadb1011 (the only soak a pull request runs)
#   soak30  the 30-minute soak smoke, mysql84 and mariadb1011: NEVER a pull request's job and not a
#           job of ci.yml at all -- since #327 it is `.github/workflows/soak.yml`'s `soak-smoke`, the
#           graph nightly.yml calls (self_test rule 6 keeps it off every pull request and keeps the
#           names coming from that file)
#   pg      the PostgreSQL target on its newest GA major (pg19)
#   pgall   the PostgreSQL target on every major the target floor keeps (pg17-pg19) + its chaos
#           scenarios + every MySQL-family source x pg17
#   pgsrc   the PostgreSQL source: pg17 + pg18 + pg19, the majors the owner's source floor keeps
#   multi   the multi-server job (mysql84 + percona97 + mariadb130)
#   e2e     the image smoke + end-to-end + the image scan
#   cluster the four contractual cluster lanes (async pair, Galera, PXC, group replication)
#   full    everything above plus the advisory (pre-release) group and its chaos cell: the union of
#           every unit, so the latest-LTS cells A-E are in it too (lv-super 2026-12-06: main and the
#           nightly run the latest-lts tier; self_test rule 10 keeps them there and keeps what a pull
#           request runs exactly as it is)
# Events: a DRAFT pull request runs base (or none) UNLESS it is labelled `ci:full`, which runs the full
# set on EVERY pull_request event, draft included (lv-super 2026-12-03: the author gets the full proof
# from the PR's own run, with no separate workflow_dispatch for the same commit); a READY one runs what
# its paths select; a tag push and workflow_dispatch run full. A main push whose scope job supplies a
# readable, non-empty diff with PUSH_PATHS=true uses that same map only to recognise the prose-only
# case: any other path, an empty diff, or PUSH_PATHS=false keeps the comprehensive main run. No run of
# THIS script's file (.github/workflows/ci.yml) runs the 30-minute soak any more: #327 moved `soak-smoke` and the two
# advisory cluster legs to .github/workflows/soak.yml, the graph nightly.yml calls on the schedule, so
# `soak30` is false for every event of ci.yml and a branch proves the smoke with
# `gh workflow run nightly.yml --ref <branch> -f long_soak=true` (the wrapper forwards that box to
# soak.yml, whose own dispatch needs the file on the default branch). No pull request runs soak30, not ci:full and not a diff of
# the soak's own files (that is what main's `soak-smoke` if said before this map, and rule 6 of the
# self-test keeps it). #449's first ready run 46774329279 broke this: a CI-only diff
# selects `full`, `full` read as "soak30 too", and the 30-minute soak's own 3600s cap turned the PR red.
# A DRAFT pull request labelled `ci:selected` (or a workflow_dispatch with `selected=true`) runs the
# PATH-SELECTED required set -- the units a ready pull request of the same diff runs -- on the draft,
# not the cheap base set and not the comprehensive ci:full (lv-worker-ci-draft-proof, owner 2026-12-06
# "will it speed up ci/cd?"). The lander adds `ci:selected` once the guard PASS marker exists for the
# head, so the required checks go green while the PR is still a draft and marking it ready is COVERED by
# them (scripts/ci-cover.sh): ready costs ~1-2 min (scope + `ci ok`), not a second full run. A run of a
# diff `ci:full` and `ci:selected` at once takes `ci:full` (the comprehensive set wins).
set -euo pipefail
cd "$(dirname "$0")/.."

# ---- the path map ---------------------------------------------------------------------------------
# First matching glob wins; `*` crosses `/` (bash [[ == ]] patterns). A path NO line matches selects
# `full`: a gap costs runner time, never a missed test (the self-test lists such paths under src/ and
# tests/, so a new module or suite gets its line). The replay that chose these lines (every failure
# the 24 PRs after #411 caused on main or in their own full runs, and its minutes) is in PR #449.
MAP='
# CI itself, the gate data and the server matrix: everything
# (the #491 pair scripts/ci-compose-pull.sh and scripts/ci-compose-require-up.sh is inside
# scripts/ci-*.sh on purpose: they gate the boot of EVERY compose job (images with one bounded
# retry, then no test until each service is running and healthy), so a change to either has to run
# every job they stand in front of -- rule 7 pins them, and lint runs both --self-tests)
.github/workflows/ci.yml                 full
scripts/ci-*.sh                          full
scripts/chaos-gate.sh                    full
# the #374 gate: it reads the NAMES CI leans on (the by-name gates and strict switches of this
# workflow, the known-red entries, the scripts and lists those files name) and lint runs it plus its
# --self-test, so `base` is the whole answer -- nothing it guards runs in a cheaper job, and the
# data it guards (ci.yml, tests/*-known-red.txt) already selects full above
scripts/named-flakes-check.sh            base
# the mechanical half of the generic guard, one step of `lint` (and lint is what --required names for
# every code diff, so a finding there is a red `ci ok`): the route is the unit that CONTAINS that job,
# because a change to the gate has to run the job that runs it -- rule 7 pins it, and lint runs its
# --self-test. Not `full`: nothing outside the diff, .github/ and scripts/ reads it.
scripts/guard-mechanical.sh              base
tests/*-known-red.txt                    full
docker-compose.test.yml                  full
docker/initdb/*                          full
# a dependency changes behaviour anywhere
Cargo.toml                               full
Cargo.lock                               full
# workflows a pull request run cannot execute (push, label, schedule)
.github/workflows/publish-image.yml      base e2e
# The two advisory reports of the nightly (nightly.yml runs them itself): that workflow has only a
# schedule and a manual trigger, so no pull request can ever reach them, and the base jobs are the whole
# cost a change to these files can cause a pull request. Named explicitly (rather than left to `.github/*`
# and `scripts/*`) because rule 11 pins this scope: widened to `full`, a typo in a nightly report would
# cost the comprehensive matrix; narrowed to `none`, the self-test of the report script would stop
# running (lint is where it runs). Rule 11 also pins the job itself: its script, its three legs, its
# release build, its rounds, its continue-on-error, and that the correctness gate of a pull request for
# tests/bench_throughput.rs (the cell that runs it for real) stays where it is.
.github/workflows/nightly.yml            base
scripts/scale-check.sh                   base
scripts/throughput-check.sh              base
# The regression half of the same report (nightly.yml guards with scripts/throughput-guard.sh and its
# throughput-guard-report job opens the owner issue). Same scope for the same reason: no pull request
# reaches the nightly, so `base` is the whole cost, and `lint` is where both self-tests run — the one of
# the script (--self-test) and the one of the committed band (--validate-baseline). The baseline is
# numbers a script generates and a human reviews in the diff: one line of it can stop gating anything
# without failing any test, and those two lint steps are the only thing that says whether it gates.
scripts/throughput-guard.sh              base
scripts/throughput-baseline.tsv           base
.github/*                                base
.claude/*                                base
# prose
docs/*                                   none
*.md                                     none
LICENSE                                  none
# the image, deployment and local tooling (tests/health.rs reads the Prometheus rules of deploy/k8s)
Dockerfile                               base e2e
.dockerignore                            base e2e
docker-compose.example.yml               base e2e
docker/gr84/*                            base cluster
docker/pxc/*                             base cluster
docker/*                                 base
docker-compose.local.yml                 base
deploy/k8s/*                             base lts slow
deploy/*                                 base
examples/*                               base
# the leg files of the PostgreSQL-as-source job (scripts/ci-pgsrc-legs.sh runs them, and
# pgsrc_legs_table()/pgsrc_rules_table() above splice their rows and rules): a PR that adds or
# edits ONLY these files must still run integration-pgsrc, so the directory selects the same
# units a pgsrc test file does -- ahead of the scripts/* catch-all, which alone would say base.
scripts/pgsrc-legs.d/*                       base lts pgsrc
scripts/*                                base
Makefile                                 base
deny.toml                                base
clippy.toml                              base
.gitignore                               base
# test data and the shared harness (it talks to every flavor)
tests/slow-tier.txt                      base lts slow
tests/common/soak*                       base groups soak soak30
tests/common/toxi.rs                     base chaos
# the neutral trio and the read the oracle takes over a PostgreSQL source (issue #57, PR S5a): the
# PostgreSQL spelling of the trio DDL, its seeded writer and that read live in these two files, so a
# change to either has to run the harness self-test of integration-pgsrc (the `harness-selftest` leg
# of scripts/pgsrc-legs.d/24-harness-selftest.sh) -- the units of the tests/common/* line below, with
# `pgsrc` added, so the MySQL family keeps every job its change selected before this line existed.
# The drift that self-test pins (one trio, two spellings) is only worth having if the job that runs
# it is selected by the file that can break it.
tests/common/workload.rs                 base groups soak chaos2 pg multi pgsrc
tests/common/oracle.rs                   base groups soak chaos2 pg multi pgsrc
tests/common/*                           base groups soak chaos2 pg multi
# suites: a changed suite runs in every job that runs it (its legs below), slow tier included
tests/chaos.rs                           base chaos pgall
# the kill-recovery suite (#307): the cells take its three MySQL-only kills (their `* cells` leg),
# the chaos cells take m3 (its toxiproxy cut) and integration-pg takes m1 (the two-family kill)
tests/chaos_recovery.rs                  base lts chaos pgall
tests/soak.rs                            base lts slow soak soak30
tests/targets.rs                         base lts slow multi pgall
tests/regressions.rs                     base lts slow multi
tests/regressions/*                      base lts slow multi
# the supervisor suite itself (pg-parity inventory row 9, V2, 2026-12-14): eleven of its cases run
# over BOTH target families -- sup_hot_units_converge_without_reordering (the hot-unit convergence
# case the row names), sup_timed_out_writes_are_fenced (the zombie fence, whose PostgreSQL form
# is pg_terminate_backend), the two dead-target cases of #789, the two late-row cases of #811,
# sup_a_build_for_one_target_keeps_what_it_buffered and the missed version of #846 -- so the route is the one
# tests/indexes.rs, tests/xa.rs and tests/bench_throughput.rs below use. The LEGS line further down keeps every sup_* name in the
# cells (their MySQL-family legs, exactly as before row 9 -- the row names cells, so the cells never
# --skip them) and hands the same filter to integration-pg, whose step supervisor (postgres target)
# runs those legs with the views materialized on a PostgreSQL server; where no such server exists
# the leg logs a note through tests/common/mod.rs Ctx::log instead of printing a SKIP, so the skip
# guard of #285 has nothing to read in a cell. Rule 2 of the self-test fails a rule narrowed back to
# base lts slow supoff: a change to this suite would then stop running the PostgreSQL legs while the
# cells stayed green (the #588 shard-D class seen from the other side). No apostrophe in this block:
# it sits inside the single-quoted MAP assignment.
tests/supervisor.rs                      base lts slow supoff pg
tests/binlog_stream.rs                   base lts slow cluster
tests/failover_source.rs                 base cluster
# the read endpoint suite (PR G2, read-endpoint plan section 7): every case of this binary
# needs a SECOND server to read from (a replica, another Galera member, another Group
# Replication member), so the cluster legs are where it proves anything -- the failover-async
# pair (mysql84a/mysql84b, mariadb114a/mariadb114b), galera114 and gr84, each with its own
# LAZYVIEW_TEST_READ_DSNS next to the family LAZYVIEW_TEST_DSNS, and strict there on the
# tests that lane can run. The same shape as tests/failover_source.rs above, which is why this
# row has no `lts slow`: one server in a cell is not a replica, a wsrep member or a GR member, and
# there every case of this binary skips (red in run 47514061057: mysql84 D, mariadb D and advisory
# D each died at the no-allowlist guard over `SKIP read_endpoint_lagging_reader_is_waited_for`).
tests/read_endpoint.rs                     base cluster
# the S2a walsender transport (#482, #57): three tests, all `pgsrc` legs of integration-pgsrc over
# the three majors the source floor keeps (pg17..pg19), so the path of this suite must name that
# job too -- rule 2 of the self-test fails when the legs run somewhere the path does not route, and
# rule 7 pins it. The steps: "transport stream + ack" (the commit and the standby status update),
# "transport over TLS" (the same session verified against the DSN certificate) and, since S2g,
# "transaction boundaries + heartbeat" (a transaction arrives as Begin with its xid, its rows, then
# the Commit whose end is the Begins final_lsn; the idle session between two commits is heard as
# Heartbeats, and a transaction the publication does not publish is never heard). `lts` is the
# default `* cells` leg of the binary; none of these tests ever runs in a cell (a cell has no
# PostgreSQL source, so each would only print a SKIP, see LEGS).
# the S2c slot lifecycle (#57): its two tests create, read and drop a real replication slot on a
# PostgreSQL SOURCE, so they are `pgsrc` legs of the step "slot lifecycle" of integration-pgsrc over
# the three pins the floor keeps (pg17..pg19), with the same require-by-name gate as the smoke and
# the transport leg. A group cell has no PostgreSQL source, so there the two tests would only print a
# SKIP for the guard of #285 to turn red: as legs of `pgsrc` they land in the --skip list of the
# cells instead. Rule 2 fails when the legs run where this rule does not route, and rule 7 pins both
# sides from the map. (No apostrophe anywhere in these blocks: they sit inside a single-quoted
# assignment, so one would end the string and break the script.)
# the H2 failover readiness verdict (#57): its one test drives `pgsrc::ha::readiness` over the
# ordinary session against a live PostgreSQL SOURCE -- it makes a slot without the failover flag,
# re-makes it through the very statement lazyview PRINTED as the fix for an operator (that is how
# "the fix names the real statement" is proven: the text is executed), and proves the verdict reads
# only by running it on a session the server itself keeps read-only, where an INSERT into a table of
# this leg is refused and the same INSERT is accepted for the operator session. No pg_stat_database
# counting and no settle windows (lv-super ruling 2026-12-11): what the leg waits for, it waits for
# as a condition with a value it knows. So it is a `pgsrc` leg of the step
# "failover readiness verdict (pg17 + pg18 + pg19, blocking)" of integration-pgsrc over the three
# pins the floor keeps, with the same require-by-name gate as the smoke, the transport and the
# slot legs; in a group cell it would only print a SKIP (a cell has no PostgreSQL source), so as
# a leg of `pgsrc` it lands in the --skip list of the cells. Rule 2 of the self-test fails when
# the legs run somewhere the path does not route, and rule 7 pins both sides from the map. (No
# apostrophe anywhere in these blocks: they sit inside a single-quoted assignment, so one would
# end the string and break the script.)
# the S2e connect preflight (#57): its one test drives the five probes of src/pgsrc/preflight.rs
# against a live PostgreSQL SOURCE -- the positive (a correctly configured source passes all five,
# as a role that holds REPLICATION and is no superuser) and every refusal the harness can create on
# a real server, each printing the statement the DBA runs. It is a `pgsrc` leg of the step "connect
# preflight (pg17 + pg18 + pg19, blocking)" of integration-pgsrc, with the same require-by-name gate
# as the smoke, the transport and the slot legs. A group cell has no PostgreSQL source to read a
# catalog from, so there the test would only print a SKIP for the guard of #285 to turn red: as a leg
# of `pgsrc` it lands in the --skip list of the cells instead. Rule 2 fails when the leg runs where
# this rule does not route, and rule 7 pins both sides from the map.
# the H1 cursor grammar (failover plan, #57): its three tests ask the SERVER what an LSN is and
# how it orders (pg_lsn text and operators) and what the cluster identity is (pg_control_system,
# current_database), so they are pgsrc legs of the step "cursor grammar live (pg17 + pg18 + pg19,
# blocking)" of integration-pgsrc over the three pins the floor keeps, with the same
# require-by-name gate as the smoke, the transport and the slot legs. A group cell has no
# PostgreSQL source, so there each would only print a SKIP for the guard of #285 to turn red; as
# legs of pgsrc they land in the --skip list of the cells. Rule 2 fails when the legs run where
# this rule does not route, and rule 7 pins both sides from the map.
# the metadata DDL of src/meta/postgres.rs (PR #667 r2): its one test applies the full DDL, every
# migration and the saved position against a real PostgreSQL server, so it is a `pg` leg of the
# step "postgres metadata DDL tests" of integration-pg -- one leg per major the job boots (pg17 to
# pg19), with the same require-by-name gate the targets_pg_ legs use. The tables are ordinary
# tables, not a replication slot, so it is not the source floor that bounds that list but the target
# floor (MIN_TARGET_MAJOR, the owner ruling of 2026-12-06), and that one is 17 too. A group cell has
# no PostgreSQL target of its own to name, so there the test would only
# print a SKIP for the guard of #285 to turn red: as a leg of `pg` alone it lands in the --skip
# list of the cells instead. Rule 2 fails when the legs run where this rule does not route, and
# rule 7 pins both sides from the map. (No apostrophe: this block sits inside a single-quoted
# assignment.)
# the build read of a PostgreSQL source (PR S3b, #57): its tests plan a view over tables read from
# pg_catalog, render the plan and run the SELECT dialect::postgres::source_select wrote for it, on
# each of the three majors the source floor keeps (pg17, pg18, pg19), so the path of this suite
# names the pgsrc job as the smoke and the slot legs do -- rule 2 of the self-test fails when the
# legs run where this rule does not route, and rule 7 pins both sides from the map. A group cell has
# no PostgreSQL source, so there these tests would only print a SKIP for the guard of #285 to turn
# red: as legs of pgsrc alone they land in the --skip list of the cells instead. LAZYVIEW_TEST_STRICT
# of the job makes every one of them a failure rather than a skip. (No apostrophe: this block sits
# inside a single-quoted assignment.)
tests/pgsrc_meta_ddl.rs                  base lts pg
# the S2g item stream (#57) and the publication gate of #668-s follow-up: three tests, each needing a
# PostgreSQL SOURCE twice over — a walsender session for the changes and a catalog read for the
# Relation message a row depends on, which a replication session refuses to answer (and the third one
# also needs TWO publications over ONE table, to read the same TRUNCATE twice: as a message where the
# publish list carries truncate and as nothing where it does not). They are `pgsrc` legs of the steps
# "items + descriptions + ack", "generic arm + position" and "the publication decides a TRUNCATE"
# (pg17 + pg18 + pg19, blocking) of integration-pgsrc, each with the same require-by-name gate. A group
# cell has no source, so there each would only print a SKIP for the guard of #285 to turn red; as a leg
# of `pgsrc` each lands in the cells --skip list instead. Rule 2 fails when a leg runs where this rule
# does not route, and rule 7 pins both sides.
# Counted with the S2h row decode (the step "row decode, one column per type family", which reads a
# real slot the same twice over and is the leg that reads the CELLS of the record - one column of
# every type family a PostgreSQL column has, Datum by Datum, against the rendering the server itself
# prints for each type: the trailing zero of a numeric(10,2), the normalised spacing of jsonb, the hex
# prefix of bytea), which no lib test holding hand-built bytes can pin, the file carries FIVE legs and
# this rule routes all five: the steps "items + descriptions + ack", "generic arm + position",
# "truncate record + publish list", "the publication decides a TRUNCATE" and that row decode, each
# with the same require-by-name gate. So the reasoning above holds for it unchanged: never in a group
# cell, always in the --skip list. The rule is not written here either: it is PGSRC_PATHS of those leg
# files, which pgsrc_rules_table() splices above (the header of scripts/ci-pgsrc-legs.sh is the
# format, and this self-test pins that every such path still routes what its file says).
# the S2i slot metrics (#57): its two tests read a real slot through PgReader and compare the two
# numbers /metrics publishes for it against the server that owns the slot -- the acked position
# against confirmed_flush_lsn of that slot, the gap against pg_current_wal_flush_lsn, and the bound
# the warning names against what pg_settings prints for max_slot_wal_keep_size -- so both need a
# PostgreSQL SOURCE twice over, a walsender session and a catalog session, exactly as the suite above
# does. They are the two `pgsrc` legs of the step "slot gauges + the keep_size warning (pg17 + pg18 +
# pg19, blocking)" of integration-pgsrc, with the same require-by-name gate. A group cell has no
# PostgreSQL source to hold a slot, so there both tests would only print a SKIP for the guard of #285
# to turn red; as legs of `pgsrc` they land in the --skip list of the cells instead. Rule 2 fails when
# a leg runs where this rule does not route, and rule 7 pins both sides from the map. (No apostrophe:
# this block sits inside the single-quoted MAP assignment.)
# the S3d catalog re-check (#57): its test holds a live slot open through ALTER TABLE and DROP
# TABLE, so it needs a PostgreSQL SOURCE twice over like the suite above — the walsender session for
# the changes and the ordinary session for the one pg_catalog statement of the flush. It is a
# `pgsrc` leg of the step "catalog re-check (pg17 + pg18 + pg19, blocking)" of integration-pgsrc,
# with the same require-by-name gate. The statement COUNT (one per flush, zero per event, the
# query_typed form) is proved by a statement-log seam in the lib tests, not on the server, so only
# the catalog-answer test is a live leg. A group cell has no source, so there it would only print a
# SKIP for the guard of #285 to turn red; as a leg of `pgsrc` it lands in the cells --skip list
# instead. Rule 2 fails when a leg runs where this rule does not route, and rule 7 pins both sides.
# (No apostrophe: this block sits inside a single-quoted assignment.)
# the S3a xid visibility fence (#57): its two tests drive the fence on a real server — the reader
# batch the stream itself filled fences Exact, a transaction a second session holds open answers
# NotYet (the live meaning of pg_visible_in_snapshot saying no, the one state a flush must not
# read over), the same xid flips to Exact when that session commits, an unreachable session
# answers Unknown with its error kept and transient, and an empty batch asks nothing at all. So
# they are pgsrc legs of the step "the xid fence (pg17 + pg18 + pg19, blocking)" of
# integration-pgsrc, with the same require-by-name gate as the slot and items legs. A group cell
# has no source to hold a transaction open against, so there they would only print a SKIP for the
# guard of #285 to turn red; as legs of pgsrc they land in the --skip list of the cells instead.
# Rule 2 fails when a leg runs where this rule does not route, and rule 7 pins both sides. (No
# apostrophe in this block: it sits inside the single-quoted MAP assignment.)
# the S4f copy-set flags (#57): its two tests ask a real server what the copy-set flags claim --
# the catalog side (gtid, two_phase, cursor_purgeable and the three MySQL-quirk flags pinned false,
# each read from pg_catalog) and the decoded-stream side (generated_in_image, old_image,
# cascades_logged, ddl_in_stream, each asserted as flag == what the server actually did). So they
# are pgsrc legs of the step "copy-set flag verdict (pg17 + pg18 + pg19, blocking)" of
# integration-pgsrc, with the same require-by-name gate as the failover readiness and preflight
# legs. A group cell has no source to decode from, so there they would only print a SKIP for the
# guard of #285 to turn red; as legs of pgsrc they land in the --skip list of the cells instead.
# Rule 2 fails when a leg runs where this rule does not route, rule 5 fails when a leg stops being
# run by name, and rule 7 pins both sides. (No apostrophe in this block.) Both rules are PGSRC_PATHS
# of the leg files that run these suites, which pgsrc_rules_table() splices above.
# the #278 index suite: shard d runs it in its OWN gated step, plus the PostgreSQL legs in integration-pg
tests/indexes.rs                         base lts slow pg
# the TLS leg of the harness itself (PR #673): its six cases need the two TLS servers of
# docker-compose.test.yml (pg17-tls and the TLS-requiring mysql84-tls), which only the comprehensive pg
# tier boots, so the route is the one tests/indexes.rs uses -- the cheap tier cells plus the pgall job
# that runs them. No apostrophe in this block: it sits inside the single-quoted MAP assignment.
tests/tls_harness.rs                     base lts slow pgall
# tests/xa.rs (the XA rows bound, review R-01) holds one test whose subject is a PostgreSQL TARGET, so
# its rule selects the pg job exactly the way tests/indexes.rs two lines above does -- the LEGS line
# below hands that test to integration-pg and the cells --skip it, and rule 2 of the self-test fails a
# rule narrowed back to `base lts slow`: a change to this suite would then stop running the leg, while
# the cells stay green (the #588 shard-D class, run 47557707367, seen from the other side).
tests/xa.rs                              base lts slow pg
# the throughput bench (pg-parity row 1, P2): the source leg stays in shard C (rule 11 pins that
# cell), and the PostgreSQL-target leg runs in integration-pg -- the step throughput (postgres
# target), the route tests/indexes.rs and tests/xa.rs above use. The LEGS line below hands the
# pg-target name to that job and the cells --skip it; rule 2 fails a rule narrowed back to
# base lts slow, because a change to this suite would then stop running the leg while the cells
# stayed green. No apostrophe in this block: it sits inside the single-quoted MAP assignment.
tests/bench_throughput.rs                base lts slow pg
# the exclusive suite (pg-parity inventory row 5, R9): one leg of it,
# exclusive_tgt_pg_target_server_restart_is_not_fatal, restarts a PostgreSQL TARGET container,
# and the only job with the pair for it (mysql84 next to pg17) is integration-pg: the LEGS line
# below hands the name there and the ci.yml step "exclusive suite (postgres target)" runs it
# by name with a PG-LEG count pin (the tests/common/pg.rs leg_ran line, the indexes/bench
# shape). The rest of the binary stays in the cells excl shard (its per-flavor loop) exactly as
# before, and the rule is widened past the tests/* line because rule 2 fails a rule narrowed
# back to base lts slow: a change to the suite would then stop running the leg while the cells
# stayed green. No apostrophe in this block: it sits inside the single-quoted MAP assignment.
tests/exclusive.rs                       base lts slow pgall
# the efficiency budgets (pg-parity inventory row 7, P4, 2026-12-14): each of the nine cases now
# measures the same work over BOTH target families, so the route is the one tests/indexes.rs,
# tests/xa.rs and tests/bench_throughput.rs above use. The LEGS line below keeps the nine names in
# the cells (their MySQL-family legs, exactly as before row 7 -- the row names cells, so the cells
# never --skip them) and hands the same filter to integration-pg, whose step efficiency (postgres
# target) runs them with the views materialized on a PostgreSQL server; where no such server
# exists the leg logs a note through tests/common/mod.rs Ctx::log instead of printing a SKIP, so
# the skip guard of #285 has nothing to read in a cell. Rule 2 of the self-test fails a rule
# narrowed back to base lts slow: a change to this suite would then stop running the PostgreSQL
# leg while the cells stayed green (the #588 shard-D class seen from the other side, as for
# tests/xa.rs above). No apostrophe in this block: it sits inside a single-quoted assignment.
tests/efficiency.rs                      base lts slow pg
# the lag trio and the statistics contract (pg-parity row 8, O2/P5, 2026-12-14): four tests of
# two suites gained a PostgreSQL-TARGET family leg (the fan writes to pg, the source stays MySQL),
# and the only job with that pair (mysql84 next to pg17) is integration-pg: the LEGS lines below
# hand the four names to it and the two ci.yml steps "health (postgres target)" and
# "view_stats (postgres target)" run them by name with the PG-LEG pins. The units split by the
# shape of each test, and the LEGS comment above tells the whole story: the three health rows keep
# cells in their units (their MySQL leg is a full scenario that must keep running in every cell,
# so --skips leaves them alone), while view_stats_balance_follows_a_postgres_target names pg alone
# the way tests/xa.rs above does, because that test has no MySQL leg at all and a cell would read
# its note-only pass as a green that measured nothing. Rule 2 refuses a rule narrowed back to
# base lts slow: a change to either suite would then stop running the pg legs while the cells
# stayed green. No apostrophe in this block: it sits inside the single-quoted MAP assignment.
tests/health.rs                          base lts slow pg
tests/view_stats.rs                      base lts slow pg
# JSON_TABLE accepts a subquery argument on MariaDB only; the suite is filtered by
# family in skips() rather than making the test print SKIP on MySQL.
tests/json_table.rs                      base groups
tests/*                                  base lts slow
# PostgreSQL. PostgreSQL-only code: it skips the MySQL flavor matrix (lv-super ruling 2026-12-02:
# kept), but the dialect must still select its pg jobs -- rule 7 pins pgall on the dialect line.
src/target/postgres*                     base lts pgall
src/dialect/postgres.rs                  base lts pgall pgsrc
# the shared rustls ClientConfig builder (D11: one provider, ring): the PostgreSQL target connect
# path (src/target/postgres/connect.rs) and the source walsender (src/pgsrc/walsender.rs) both build
# their TLS session here, so a change to it runs the pg target legs AND the source legs (the TLS one
# included: integration-pgsrc runs it in the step "transport over TLS").
src/tls.rs                               base groups pg multi pgsrc
# the live-server harness of the SQL audit (task_e8ea84d243ab, cfg(test)-only: never compiled
# into the library or the binary): it serves the two in-crate live-leg modules only, so its
# route is exactly the two jobs that run those legs. target::postgres::live runs by name in
# integration-pg (the step "target-side live SQL leg", unit pg), pgsrc::catalog::live in
# integration-pgsrc (the step "catalog live SQL leg", unit pgsrc); base covers the compile of
# the lib tests (the cells run them with no server, where they skip). A change here that broke
# the harness would otherwise ship while both live steps stayed green on the old binary shape.
src/livetest.rs                          base pg pgsrc
# the shared cfg(test) wire fake of the answered-ErrorResponse PostgreSQL server (the same fake both
# supervisor::is_overload and engine::connect::server_gone are judged against): cfg(test)-only, never
# compiled into the library or the binary. Its consuming tests are the lib unit tests of the supervisor
# and of the engine slots module: no server needed, they run in the lib binary of the base job, so a
# change that broke the canned wire could not hide behind those two classifiers staying green.
src/testutil.rs                          base
src/pgsrc/*                              base pgsrc
src/pgoutput*                            base pgsrc
# replication: binlog, positions, GTIDs, fences (version-sensitive: every flavor)
src/binlog*                              base groups chaos cluster soak pg
# the PostgreSQL flavor of the copy set (H1, failover plan, #57): the LSN text, the numeric order
# of Cursor and the capability answers of the family (src/source/postgres/). The rest of the line
# repeats src/source/* below it, because rule_of takes the FIRST match and rules do not accumulate
# (the tests/xa.rs pair two screens up): what an edit of these files must run is spelled out in
# full -- pgsrc included, because the live proof of the grammar is the step "cursor grammar live"
# of integration-pgsrc (rule 7 pins it), the same way the src/pgsrc/* line keeps its own live legs.
src/source/postgres/*                    base groups chaos cluster soak pg pgsrc
src/source/*                             base groups chaos cluster soak pg
src/fence*                               base groups chaos cluster soak pg
src/meta.rs                              base groups chaos2 cluster soak pg
# the metadata DDL of the PostgreSQL family (PR #667): the tables, the translated migration list,
# the name index, the convenience view and the position column of the lazyview schema, all of them
# PostgreSQL-only -- no MySQL flavor can reach this code (the family that decides is the one of the
# META connection, and the engine reaches the PostgreSQL arm only from S5d-2), so it names no cell:
# the lib tests are base, and the server that has to run the DDL is the one integration-pg boots
# for the suite tests/pgsrc_meta_ddl.rs, whose legs name the same unit (rules 2 and 7 pin both
# sides of that).
src/meta/postgres.rs                     base lts pg
# SQL shaping: plans, lookups, writes, cascades, catalog, DDL (optimizer-sensitive: every flavor;
# #410 failed on mysql80/mysql84/percona84 only)
src/analyze*                             base groups pg
src/access*                              base groups pg
src/catalog*                             base groups pg
src/ddl*                                 base groups pg
src/dialect/*                            base groups pg multi
src/target/*                             base groups pg multi
src/mv.rs                                base groups pg multi
# the write order of a table with a declared UNIQUE (#650): the part of the diff planner that
# orders a chunk, so the same routes as src/mv.rs above (self-test rule 1 needs a line here)
src/mv/order.rs                          base groups pg multi
src/mv/collate.rs                        base groups pg multi
# the write the target refused for a duplicate key while the chunk still holds the write that frees
# its value (#661): the half of the same write path as src/mv/order.rs above -- the chunk ordered by
# the target index, the refused row written again after the statements that freed its value -- so the
# same routes as its two siblings, and the live proof of it on a real target is the by-name leg
# target::postgres::live::write_tx_defers_a_23505_and_keeps_the_chunk of integration-pg (self-test
# rule 1 needs a line here, the same way the collate pair two lines up does)
src/mv/defer.rs                          base groups pg multi
src/exec.rs                              base groups pg multi
src/accumulate.rs                        base groups pg
src/cascade.rs                           base groups pg
src/plan_swap.rs                         base groups pg
src/lookback.rs                          base groups pg
src/datum.rs                             base groups pg
# orchestration: the stream loop, flushes, builds, swaps, locks, memory
# The engine is src/engine/, one file per concern, since the pure-move split, so every module of it
# is the orchestration code src/engine.rs was and both routes carry the same units. The old path
# keeps its line: rule 1 needs one for src/engine/* (an unmatched path falls to full, which is wider
# than the set here and would also hand a PR the heavy set), and rule 8 pins a diff of the old path
# as the cheap WIP scope (an apostrophe in these blocks would end the single-quoted MAP assignment,
# so they keep none).
# #856: the engine half of the PostgreSQL source lives in this one file -- the PgItem arms of
# on_item, on_postgres_rows, on_postgres_truncate -- and so does the live leg of the record it
# routes: scripts/pgsrc-legs.d/25-build-truncate-vs-swap.sh, whose map row is
# `lib engine::stream::live::` with unit pgsrc alone. The line below cannot carry that unit, and
# the gap is what the bug cost: a change here selected no job with a PostgreSQL source, so no
# job could see a TRUNCATE during a build. Rule 2 of the self-test asks a file to route the units
# of the legs its own tests are, and the cells lose the filter to --skips by that row.
src/engine/stream.rs                     base lts slow chaos2 supoff cluster soak pg pgsrc
# M1b of #57: the live legs of the engine-built PostgreSQL metadata store and lock, the rows
# `lib engine::meta_live::` of scripts/pgsrc-legs.d/26-meta-engine.sh, unit pgsrc (rule 2, as above).
src/engine/meta_live.rs                  base lts slow chaos2 supoff cluster soak pg pgsrc
src/engine.rs                            base lts slow chaos2 supoff cluster soak pg
src/engine/*                             base lts slow chaos2 supoff cluster soak pg
src/supervisor.rs                        base lts slow chaos2 supoff soak pg
src/coord.rs                             base lts slow chaos2 cluster soak pg
src/mem.rs                               base lts slow chaos2 soak pg
src/config.rs                            base lts slow cluster soak pg e2e
src/main.rs                              base lts e2e
src/cli.rs                               base lts e2e
# The outer-interface contract is a no-server lib and unit-job check.
src/interface.rs                         base
# what the soak and the health suite read
src/health/*                             base lts slow soak
src/metrics.rs                           base lts slow soak
src/stats*                               base lts slow
# the shared dedup core and the key-buffer sets: they run under EVERY view on EVERY flavor, so a
# change to them selects at least the latest-LTS cells of every family AND the slow tier (lv-super
# ruling 2026-12-02, after the #449 guard PASS noted these routes skipped the flavor matrix; rule 7
# pins it). Their unit tests are the copy set, kept in `lint` (base) as before.
src/dedup/*                              base lts slow pg
src/intset.rs                            base lts slow pg
# tracing: spans, the exporter, the OTLP config (the copy set) and the propagation headers. Off by
# default and unit-proven, so it skips the MySQL flavor matrix (lv-super ruling 2026-12-02: kept)
src/otel*                                base lts
src/otel/*                               base lts
src/alloc_measure.rs                     base lts
# the nightly report of the dedup core (src/scale_check.rs): a cfg(test) module of the lib test
# binary, measured in release by the `scale` job of .github/workflows/nightly.yml and filtered out of
# ci.yml debug lib steps (they run the same sweep in minutes for a column that means nothing there).
# No cell reads a report, so the base jobs (build, unit, lint, helm, deny, features) are the whole
# thing it can change; its leg is `none`, which is where the self-test learns that the run which has
# it is the nightly.
src/scale_check.rs                       base
src/secrets*                             base lts
src/lib.rs                               base lts
'

# ---- where every test runs (the legs) -------------------------------------------------------------
# <binary> <tests> <units...>: the tests of <binary> whose name contains <tests> (libtest's own
# substring filter; `*` = the binary's other tests) run in the jobs of <units>; a test belongs to the
# longest filter it contains. `cells` = whichever integration cells a run has (lts, groups, supoff).
# `none` = no CI job, by design, with the reason after it. A binary without a `*` line has `* cells`
# (shard D takes every new suite); `* -` = the binary has no other tests (one outside its filters fails).
# The child-only tests of tests/harness-children.txt join as `child` legs: their parent spawns them,
# and scripts/ci-run-binaries.sh skips them in every run, so --skips leaves them out. The cells skip every filter whose units do not include
# `cells` (--skips), so a test is filtered out of the cells only when another job runs it, and the
# self-test fails if any test of the build belongs to no job, if a filter matches nothing, or if a
# job runs a binary no line names (the #358 "runs nowhere" class).
# The two chaos_recovery kills are legs of their own, not the binary's `* cells`: a group cell has
# no toxiproxy daemon (m3_connection_crash_mid_flush's cut has no link to arm) and no PostgreSQL
# target (m1_kill_with_a_mysql_and_a_postgresql_target has no second family), so in a cell each would
# only print a SKIP, which #285's skip guard turns red. As legs of `chaos` and `pgall` they fall into
# the cells' --skip args by the rule above, and run for real where ci.yml runs them: m3 in the chaos
# cells' step "recovery kills", m1 in integration-pg's "recovery kill on a PostgreSQL target" (that
# step needs the comprehensive set's PostgreSQL target, so the leg is `pgall`, tests/chaos.rs's
# shape).
# The S2a walsender transport (#482) is the same shape: its tests open a real walsender session and
# assert the SERVER's confirmed_flush_lsn, so they need a PostgreSQL SOURCE; a group cell has none, so
# tests/common/pg.rs's servers_or_skip would only print a SKIP, which #285's guard turns red. As legs
# of `pgsrc` they fall into the cells' --skips by the rule above and run for real in
# integration-pgsrc: the plaintext session in "transport stream + ack", on each pin of the floor
# (pg17..pg19), and the TLS one (S2a-tls) in "transport over TLS" on pg17-tls, the grid's only ssl=on
# server. Both are legs of their own rather than part of the binary's default `* cells` leg (which
# takes only what the two filters do not name here: the shared `common::benchwork` units the suite
# links). A THIRD test that needs a PostgreSQL source would have to be named here the same way —
# leave it out and the cells' skip guard is what catches it, red rather than quietly green. The loop
# itself (src/pgsrc/walsender.rs) is proven by the lib tests of `pgsrc::walsender::tests::`, named as
# a `pgsrc` leg because integration-pgsrc's step "walsender loop" runs them by name.
# S2g (#57) added that third test the paragraph above foretold:
# pgsrc_transport_streams_a_transaction_whole_with_beats_between_commits reads one transaction off a
# real slot as Begin (with its xid) plus rows plus the Commit that closes it (its end just past the
# commit record the Begins final_lsn points at), and
# hears the idle session as Heartbeats between two commits, so it needs a source and is a `pgsrc`
# leg of the step "transaction boundaries + heartbeat (pg17 + pg18 + pg19, blocking)". The half of
# that proof which needs no server — the same events off a scripted walsender, the empty transaction,
# a beat a full queue drops, the byte charge of the new events — is the new lib tests under
# `pgsrc::walsender::tests::`, which the same "walsender loop" step names one by one.
# The #521 TLS legs of `lib` are that shape on the target side: the two verify_full_* tests of
# src/target/postgres/connect.rs open a real TLS connection to the pg17-tls target, and only the
# comprehensive set starts that service, so in a group cell they would only print a SKIP. As a leg
# of `pgall` (the unit of the pg=full tier, the one that puts pg17-tls in SERVICES) they run for real
# in integration-pg's step "PostgreSQL target TLS leg", which greps each name and refuses a SKIP.
#
# S2c (#57) is the same shape again: both tests of tests/pgsrc_slot.rs need a PostgreSQL SOURCE (a
# real replication slot in pg_replication_slots), so the cells skip them and the step "slot lifecycle
# (pg17 + pg18 + pg19, blocking)" of integration-pgsrc runs each by name with the same gate. The
# binary has no other test, so its default `* cells` leg takes nothing from shard d beyond these two.
# The two lib legs are the S2c rules that need no server — the slot name from LAZYVIEW_INSTANCE_ID,
# the LSN text a Cursor holds, the flush point a keepalive may carry, the ALTER_REPLICATION_SLOT text
# for an operator-configured slot, the statements this module may write, and the option list of
# CREATE_REPLICATION_SLOT in the transport. `base` is the unit job that runs every lib test; `pgsrc`
# is the step "postgres source code", which names each of them again — rule 5 fails if the step stops
# naming one, the same gate #482 built for the transport's two tests.
#
# S2g (#57) is the same shape a third time, on the layer above the transport. The one test of
# tests/pgsrc_items.rs reads a real slot through PgReader, so it needs a source twice over: the
# walsender session for the changes, and a catalog read for the Relation message every row depends on
# (a replication session answers no such query, which is why the reader opens a second session — the
# test proves that design by its effect). The cells skip it; the step "items + descriptions + ack
# (pg17 + pg18 + pg19, blocking)" runs it by name with the same gate. Its other half, the mapping of
# events to items, needs no server and is the six lib tests under pgsrc::stream::tests::, which the
# step "postgres source code" names one by one.
#
# S2g's part 3 adds the generic surface on top of that layer, and it is routed the same way: the
# second test of tests/pgsrc_items.rs opens the same stream as Reader::connect_postgres and reads it
# as Reader::next answers, which is what the engine's on_item sits on, and it needs a source for the
# same two reasons plus a slot to compare the persisted position against. The step is "generic arm +
# position (pg17 + pg18 + pg19, blocking)"; the four names under `engine::stream::tests::` that pin
# the arm's answers (a change refused with a message naming S2h's decode and S2j's feed, the
# no-change items accepted, the drain queue's charges, and the config refusal that keeps the arm
# unreachable) are named one by one
# in "postgres source code", beside the six that pin the mapping below it.
#
# S2i (#57) is the same shape again, on what the engine publishes for a slot. The two tests of
# tests/pgsrc_metrics.rs read a real slot through PgReader and compare the two gauges' numbers with
# the server that owns the slot: lazyview_pg_flush_lsn against that slot's confirmed_flush_lsn after
# the ack (the position a restart really resumes from), lazyview_pg_slot_lag_bytes against the server's
# own pg_current_wal_flush_lsn and against what the burst it just wrote costs, and the bound of the
# warning against what pg_settings prints for max_slot_wal_keep_size on a session that was opened with
# that setting (the parse of both of the setting's shapes is proven live, not only in the unit test).
# Like the two suites above, they need a source twice over — the walsender session and the catalog
# session — so the cells skip them and the step "slot gauges + the keep_size warning
# (pg17 + pg18 + pg19, blocking)" of integration-pgsrc runs each by name with the same gate. Their
# scripted half needs no server and is named in the two steps that already own those modules:
# pgsrc::walsender::tests::the_two_positions_the_slot_gauges_are_measured_from (the two positions the
# walsender shares, in the "walsender loop" step beside the backpressure test whose queue it also
# reads now) and pgsrc::stream::tests::the_slot_lag_is_the_servers_position_minus_what_this_instance_acked
# with the two slot rules — the parse and the one-line-per-crossing latch — in "postgres source code"
# beside the six stream tests and the slot rules of S2c.
# H1 (#57, the failover plan) is the same shape a fourth time: the three tests of
# tests/pgsrc_cursor.rs ask the server for the LSN text and order (pg_lsn output and operators)
# and for the cluster identity (pg_control_system, current_database) that the copy-set Cursor
# (src/source/postgres/cursor.rs) claims to spell and order correctly — facts about PostgreSQL's
# output that only a server can answer for — so the binary is a pgsrc leg of the step "cursor
# grammar live (pg17 + pg18 + pg19, blocking)", with the same require-by-name gate. The lib leg
# `source::postgres::cursor::tests::` is the pure-code half of the same rules (numeric order, the
# round trip, the carried identity, the refusals), named again by the step "postgres source code"
# beside the slot ones; the drift test of pgsrc::slot::tests:: pins the copy-set grammar to the
# slot module's, and the slot leg already names it. The copy set answers for the family's eleven
# capability flags too (src/source/postgres/mod.rs, what `Flavor::detect` returns), and S2e's
# preflight (#668) holds the probed copy of the same flags in the host, which the copy set may not
# read — so `pgsrc::preflight::tests::the_copy_set_and_the_preflight_agree_on_one_caps` is what
# keeps the two one answer, and it is named by that same step, beside the preflight's own names.
#
# failover_source (PR #558), the four filters after binlog_stream: the purge scenario is its own
# step of the integration job (ci.yml, one flavor at a time: a live dump pins the binlogs of a
# MariaDB server while it purges), so the cells must not run it. The three topology filters are
# not the cells either: a single shard server is not an async pair, a wsrep member or a GR
# member, and the visible skip of the wrong topology would trip the shard skip guard (red in run
# 47493182175's mariadb D, advisory D and supervisor-off D). All four are cluster legs, pairing
# each test with the topology job that filters it -- the manifest audit of 'build test binaries'
# reads the filters a job holds, so a leg nobody's job selects is an error (run 47493182175:
# "3 test(s) belong to [cluster], but no job of those units selects them"). One of the four
# steps is gated off with `if: false` while its issue blocks it (#945 pxc -- #569 was its lock,
# whose lease leg failover_pxc_lease_standby runs --; the mysql84 promote leg runs again since the
# #576 fix, the galera and mariadb114 promote legs since #568, and the gr one since the #570 fix) --
# blocked legs, recorded as such in ci.yml, not passing ones; one line each re-arms them when the
# issues land.
# failover_endpoint_ (#684) is a fifth cluster leg of the same kind: it moves one endpoint name from
# the async pair's writer to its promoted reader under a running engine, so it needs the pair too.
#
# read_endpoint (PR G2) is `cluster` alone, not `cells cluster` like the two rows above it: every
# case of that binary -- the anti-vacuity one included, which asserts that a reader the run was *not*
# pointed at answers no connection of the schema -- needs a second server present, so on one server
# in a cell eight of the ten skip and the no-allowlist guard fails the shard (measured in run 47514061057:
# the mysql group D, the mariadb group D and its advisory twin, each red at "skip guard (no SKIP, no
# ignored tests)" over `SKIP read_endpoint_*` lines). A case added there without a route of its own
# lands in `cluster`, where the anti-vacuity loop of the cluster legs has to see it run: the answer CI
# should give, not a silent skip. Its steps in ci.yml name the family's cases for the same reason.
#
# public_surface (the crates plan, 2026-12-07) is the compile-and-call pin on the API lazy-wire-fire
# builds against: the seven items that were `pub(crate)` when lwf's host code was measured by rustc
# (source::{parse_set,render_set,merge_gtid}, source::mysql::{GtidSet,gtid_missing},
# catalog::HEX_PARAM, Undecodable::tag) plus the trait impls that code builds on (Display/Ord of
# Position, Ord of SpaceId, Clone/Debug/Default of IdSet, the P/U bounds of Buffer<Position,String>),
# plus `binlog::ImageMap` with its `of` / `slot_of` / `column_of` — the ninth item, `pub` and ungated
# for lwf's #612 migration (it builds a slot map host-side, and a shared module's item must be public
# with `service` off).
# tests/ is a separate crate, so a pub(crate) slip is a compile error there and nowhere else -- inside
# src/ the two spellings compile alike, and a trait impl compiles whether or not anyone outside can
# call it. Both jobs that run it are `base` units and name every test of it by name (unit from the
# build-tests artifact, six tests; nodefault in the shape lwf really builds --no-default-features plus
# roaring,testkit -- seven, the sixth the testkit seam, which is pub only under that feature, and the
# seventh the ungated ImageMap pin, which runs in both shapes), and
# it needs no server, so no cell shard runs it a third time.
#
# tls_harness (PR #673) is that shape a third time, and the most literal instance of it: every one of
# its six cases needs a TLS server, so NO cell runs the binary -- its `*` leg is `-` (no other tests),
# which also keeps shard D from ever taking it, and a seventh case added without a leg here fails the
# self-test as an orphan instead of landing in a cell where it could only print a SKIP. Its `common::`
# leg is `none`, exactly like chaos's: tests/common's own unit tests are compiled into this binary as
# they are into every suite (28 of its 34 tests), and the cells run them in the other binaries. All six
# cases are
# `pgall` legs of the one step that has both servers, integration-pg's "harness TLS leg" -- the tier
# that puts pg17-tls AND the TLS-requiring mysql84-tls in that job's SERVICES. Four of them are the
# PostgreSQL half (pg_stat_ssl says TLS for a DSN that asks and plaintext for one that does not, and the
# host-name and `verify-ca` refusals), two the MySQL-family half (`Ssl_cipher` for `require_ssl=true`,
# and the refusal of the same DSN with every TLS parameter stripped).
# The step names each case and greps its own log for it, and it sets both gates that make a SKIP
# impossible rather than invisible: LAZYVIEW_TEST_REQUIRE_PG_TLS=1 (a missing DSN or CA is a panic, the
# switch tests/tls_harness.rs reads) and LAZYVIEW_TEST_STRICT=harness_ (the shared strict seam, which
# also catches the file's one remaining skip path: the control case on a server that turns out not to
# require TLS). One more gate sits under the servers themselves: the job's skip guard, red on any SKIP
# line in any log.
# tests/xa.rs (the XA rows bound of review R-01, PR #588) is that shape again on the PostgreSQL TARGET
# side: xa_shed_rows_on_a_postgres_target_are_repaid_by_the_unit_sweep measures what the bound costs
# a view whose target is PostgreSQL, and what the sweep charges it back -- pass T pages that family's
# units with one keyset statement per chunk (src/target/postgres.rs, TargetUnitsPg), so the whole read
# this test once priced is the fallback it must no longer take -- and so it needs a PostgreSQL server
# next to its MySQL source. A group cell
# has none (LAZYVIEW_TEST_PG_DSNS unset), so there tests/common/pg.rs servers_or_skip can only print a
# SKIP, and the job-ending skip guard of #285 turns a SKIP in a job that holds the test into a red with no
# allowlist: run 47557707367 lost "integration (latest-lts group, shard D)" and "integration
# (supervisor-off group, shard D, supervisor off)" exactly that way, while every local run had the test
# for real. So it is a leg of `pg`: the cells lose it to --skips by the rule above (neither shard-D leg is
# given it any more) and integration-pg runs it for real in its step "XA rows shed on a PostgreSQL target"
# -- mysql84 next to pg17 on the full tier, next to pg19 on the fast tier, the pair its precedent uses
# (the indexes PostgreSQL leg, ci.yml step "indexes (postgres target)", with the require-by-name gate of
# the #521 TLS leg). `pg` and not `pgall`: the step runs in BOTH tiers of that one job, and integration-
# pg-multi, the other job of pgall, runs no xa binary -- naming it would claim a cell that does not read
# this suite. LAZYVIEW_TEST_STRICT=xa_ plus REQUIRE_PG=1 make a skip of this test a failure there, so the
# number the finding rests on (that read count does not grow with the view) is proven in CI, not assumed.
# The target floor (owner ruling 2026-12-06, "we dont need to support <17 target") adds one lib leg
# of its own: `target::postgres::connect::tests::the_target_floor_refuses_16_and_accepts_17` names
# the number MIN_TARGET_MAJOR refuses, the way the two `pgsrc::transport::tests::` names of the
# "postgres source code" leg (scripts/pgsrc-legs.d/01-postgres-source-code.sh) name the source's
# floor. It needs no server — the answer it checks is the number, not a socket — so it
# is a `base` leg like every other lib test, and a `pg` leg on top: ci.yml's step
# "target floor (a pre-17 PostgreSQL target is refused at connect)" of integration-pg names it with
# the require-by-name gate, so the job that owns the target proves the floor too. `pg` and not
# `pgall`: the step runs in BOTH tiers of that job, exactly like the
# `target::postgres::live::` leg below.
# The SQL audit (task_e8ea84d243ab, 2026-12-10) adds the lib leg row below:
# `target::postgres::live::` (unit pg) — the in-crate live legs of src/target/postgres.rs (session
# setup + pg_backend_pid, the catalog probes and the swap renames, hand_made, the CONCURRENTLY
# reconcile and its INVALID sweep, the write statements, the fence, and the write of a declared
# UNIQUE the target refuses on a value the chunk frees (#661) — the one leg of the row that needs a
# nondeterministic collation and so says SKIP when a server cannot make one — run by name per major
# by the ci.yml step "target-side live SQL leg" of integration-pg with LAZYVIEW_TEST_REQUIRE_PG=1
# (every major on the full tier, the newest GA on fast). `pg` and not `pgall`:
# integration-pg-multi runs no such step, and naming it would claim a cell that does not read these
# tests.
# The PostgreSQL-as-source rows (the `pgsrc_*` suite legs and the `lib pgsrc::*::`,
# `lib dialect::postgres::tests::` and `lib source::postgres::cursor::tests::` filters of the same
# job) are NOT written here: each leg is a file of scripts/pgsrc-legs.d/ and legs() splices
# pgsrc_legs_table() below for them -- a row's filter, its units and the names that prove it live in
# the file that carries the step's command, so a new PG source PR adds one file and never touches
# this table (the `# ci-run-block:` convention of #707, extended to this job). The prose of those
# rows lives above the fields of their file, including the catalog legs of src/pgsrc/catalog.rs
# (COLUMNS_SQL, the relkind probe with its view/matview/sequence refusals, KEYS_SQL — broken when
# the audit found it and fixed by S2g part 2 (#689) — and FK_SQL, scripts/pgsrc-legs.d/02-...) and
# the GROUP BY scoping legs of src/pgsrc/group_scope.rs (Scoping::POSTGRES: GROUP BY <alias>
# resolving while HAVING <alias> answers 42703, a grouped PRIMARY KEY determining the row while a
# UNIQUE NOT NULL key, half a composite key, an expression on a key and another table's key in a
# join all answer 42803, and LATERAL plus DISTINCT ON running on the server while lazyview refuses
# both by name, scripts/pgsrc-legs.d/20-...): each filter is the whole module, so rule 5 requires
# every new leg of it by name in its leg file. What stays here is what no leg file owns: the
# target-side rows, the throughput legs of integration-pg below, and every cell leg.
# bench_throughput_pg_target (pg-parity inventory row 1, P2, 2026-12-13): the throughput table of
# tests/bench_throughput.rs with the views on a PostgreSQL TARGET. The name used to live in shard C
# of the integration job, where no PostgreSQL server exists at all (LAZYVIEW_TEST_PG_DSNS is set
# only in the three PostgreSQL jobs): the test printed one MEASURED note saying it measured nothing
# and the cell went green on zero PG numbers — the leg that claims to exist and does not run, which
# is exactly what the LEGS self-test below exists to catch (its comment tells how the pgsrc line
# once named pgsrc_replication by hand). The name is a leg of `pg` now: the ci.yml step
# "throughput (postgres target)" of integration-pg runs it for real — mysql84 next to pg17 on the
# full tier and pg19 on the fast one, the pair the XA leg uses — with LAZYVIEW_TEST_STRICT=bench_
# plus REQUIRE_PG=1 (a lost server or a lost opt-in is a FAILED test, tests/common/pg.rs
# servers_or_skip), the test required BY NAME in the step, a PG-LEG count pin (the indexes step's,
# tests/common/pg.rs leg_ran) and a refusal of a JSON without windows of leg "pg". The cells lose
# it to --skips by the rule above, and the SOURCE leg (bench_throughput_shapes) stays in shard C
# exactly where it is: rule 11 pins that cell as the pull request's correctness gate for this
# suite, and the nightly table (nightly.yml) stays the advisory report it is. The suite's own rule
# gained `pg` (the shape of tests/indexes.rs and tests/xa.rs above) so rule 2 routes a change to
# this suite to the job that runs its PostgreSQL leg.
# exclusive_tgt_pg_target_server_restart_is_not_fatal (pg-parity inventory row 5, R9) is the same
# shape one step further: the PostgreSQL TARGET server restart, proven where the pair exists —
# mysql84 next to pg17 in integration-pg, the ci.yml step "exclusive suite (postgres target)",
# require-by-name plus a PG-LEG count pin (the shape of the indexes, XA and bench legs above) and a
# refusal of any SKIP line for the test. The excl shard loop of the cells keeps the rest of
# tests/exclusive.rs exactly as it was and runs this name with it skipped, because a cell has no
# PostgreSQL server at all: tests/exclusive.rs gates the leg on
# LAZYVIEW_TEST_PG_EXCLUSIVE=<flavor>=<container> and, in a run that claims a PostgreSQL target
# (LAZYVIEW_TEST_REQUIRE_PG=1), skipping is what strict turns into a failure — the leg cannot pass
# vacuously. The file's rule above gained `pgall` for the same reason rule 2 asks it of
# tests/indexes.rs.
# efficiency_* (pg-parity inventory row 7, P4, 2026-12-14): the nine statement-count and work-budget
# cases of tests/efficiency.rs, measured over BOTH target families. Unlike every other row here the
# SAME filter is a leg of two jobs, because each case body now runs twice: once with the views on the
# MySQL-family source — what these budgets judged before row 7, and what the integration cells still
# run, which is why the row names `cells` (skips() above drops a leg from the cells only when a `*`
# row of that binary lacks `cells`, and neither applies here) — and once with the views on a
# PostgreSQL target, which is the ci.yml step "efficiency (postgres target)" of integration-pg:
# mysql84 next to pg17 on the full tier and pg19 on the fast one, the pair the throughput leg above
# uses, with LAZYVIEW_TEST_STRICT=efficiency_ plus REQUIRE_PG=1 so a lost server or a lost opt-in is
# a FAILED test instead of a skip, the nine names required BY NAME, and the PG-LEG count pin of the
# indexes step above (tests/common/pg.rs leg_ran) refusing a run where no case ever reached a server
# — the vacuous-green class row 1 found, which a budget test is exactly the tool to catch, since
# mv_queries is bumped both by src/mv.rs and by src/target/postgres.rs and only this step sets the
# second path running. A cell has no PostgreSQL target to point a view at, and there the leg must say
# so WITHOUT a SKIP line: the cells hold these nine names for their MySQL proof, and the skip guard of
# #285 reads a SKIP in a job that holds the test as a red with no allowlist (run 47557707367), so
# tests/efficiency.rs pg_target_or_note logs a note through Ctx::log — the shape of tests/indexes.rs
# pg_target_or_note, whose own rule gained `pg` the same way.
# sup_* (pg-parity inventory row 9, V2, 2026-12-14): the supervisor suite, whose decisions -- which
# units to refresh, in which order, with how many writes in flight -- have never been made for a
# PostgreSQL target, because nothing in tests/supervisor.rs named one. Two cases now run one shared
# case body over BOTH families (the case_both / with_pg shape of tests/indexes.rs, its
# pg_target_or_note included): the hot-unit convergence case the row names and the zombie-fence case.
# The two dead-target cases of #789 and the two of #811 (a row only a target's own
# retry or build saw) joined them the same way, and so did what a build for one target buffers and
# the one of #846 (a version that went live without a target).
# The ci.yml step "supervisor (postgres target)" of integration-pg runs them -- mysql84 next to pg17
# on the full tier and pg19 on the fast one, the pair the throughput leg above uses -- with
# LAZYVIEW_TEST_STRICT=sup_ plus REQUIRE_PG=1 so a lost server or a lost opt-in is a FAILED test, the
# libtest names required BY NAME, and the PG-LEG count pin of the indexes step above
# (tests/common/pg.rs leg_ran) refusing a run where neither case ever reached a server: the
# vacuous-green class row 1 found, which this suite is exactly the tool to catch, because
# supervisor_zombie_kills is bumped from the same supervisor tail for both target families
# (src/supervisor.rs:1818) and only this step puts a PostgreSQL target behind it. Unlike every other
# row here the SAME filter is a leg of two jobs, because each of the two case bodies runs twice: once
# with the views on the MySQL-family source -- what every cell of the grid has always run, and what
# the integration cells still run, which is why the row names `cells` (skips() above drops a leg from
# the cells only when a `*` row of that binary lacks `cells`, and neither row here does) -- and once
# with them on a PostgreSQL target. A cell has no PostgreSQL target to point a view at, and there the
# leg must say so WITHOUT a SKIP line: the cells hold these names for their MySQL proof, and the skip
# guard of #285 reads a SKIP in a job that holds the test as a red with no allowlist (run
# 47557707367), so tests/supervisor.rs pg_target_or_note logs a note through Ctx::log -- the shape of
# tests/indexes.rs pg_target_or_note, whose own rule gained `pg` the same way. The whole-view refresh
# strategy has no leg of its own here: its two unit-cursor cases (sup_whole_view_refresh_runs_from_the_
# unit_cursors and the grouped-window sweep beside it) declare no PostgreSQL target, so the family the
# leg would add is open work. It is no longer refused by the engine: since 02-mem-chunk-whole-read the
# sweep walks a PostgreSQL target too (pass T pages that family's units by keyset statement,
# src/target/postgres.rs TargetUnitsPg), and the chunked form of a PostgreSQL target's whole read is
# what this job's XA leg asserts by name (tests/xa.rs
# xa_shed_rows_on_a_postgres_target_are_repaid_by_the_unit_sweep).
# The lag trio and the statistics contract (pg-parity inventory row 8, O2/P5, 2026-12-14): the
# four rows at the bottom of this table hand one PostgreSQL-TARGET family leg of each of four
# tests to integration-pg — lag_grows_while_the_reader_is_held, lag_reports_the_gap_after_a_restart
# and alert_rules_behind_source_and_paused_reader (the lag gauge, the held reader and the shipped
# LazyviewViewBehindSource rule with the view's table on PostgreSQL) and
# view_stats_balance_follows_a_postgres_target (scripts/stats-check.sh's balance contract over a
# PostgreSQL target). The ci.yml steps "health (postgres target)" and "view_stats (postgres
# target)" run them by name with REQUIRE_PG=1 plus a STRICT naming them (a lost server or opt-in
# is a FAILED test, tests/health.rs and tests/view_stats.rs pg_target_or_note), each required BY
# NAME, and one PG-LEG line per test (tests/common/pg.rs leg_ran) pinned — the discipline of the
# XA, bench and indexes legs above. The units differ between the two halves, and the difference is
# the shape of each test. The three health rows keep `cells` IN them: those tests are MySQL
# subjects first, their MySQL leg is a full scenario that must keep running in every cell on every
# flavor (the --skips rule above leaves a row whose units name cells alone), and the PostgreSQL
# leg is the added family dimension beside it. The view_stats row names `pg` ALONE, the way tests/xa.rs
# and bench_throughput_pg_target above do: view_stats_balance_follows_a_postgres_target has NO
# MySQL leg — its whole body is the target leg — so with no target published it notes why and
# returns Ok, and Ctx::log is the harness's captured stdout (a passing test's notes are hidden), so
# in a MySQL cell it would be a green that measured nothing. --skips therefore filters it out of
# the cells (a harness ctx.skip would print SKIP and red this job's own skip guard instead: the #285
# rule, run 47557707367), and the only run of it is the step above, where LAZYVIEW_TEST_REQUIRE_PG=1
# turns a missing target into a FAILED test instead of a note. The two suites' MAP rows above gained
# `pg` for rule 2, which is what keeps each of these four legs running somewhere on a change.

# idx_pg_interrupted_index_build_converges_after_restart (#278 pg-parity row 2, 2026-12-14) is the
# twin of idx_pg_concurrently_invalid_swept two rows below and takes the same routing for the same
# reason: its subject is a CREATE INDEX CONCURRENTLY on a PostgreSQL TARGET that the engine loses to
# kill -9, so no cell has a server it could run against. A cell would only print a SKIP, and
# STRICT=idx_ (the indexes step of shard D) turns a SKIP of an idx_ test into a FAILED one — a red
# that says nothing about the feature, the run 47557707367 class of the xa leg above. It is a leg of
# pg and pgall: the ci.yml step "indexes (postgres target)" of integration-pg runs it for real, on
# the mysql84 next to pg17 (full tier) or pg19 (fast tier) pair that step already boots, and counts
# its PG-LEG line with the rest (tests/common/pg.rs leg_ran, and the n > 0 refusal of that step).
# Shard D filters it by name in its own step, where the comment at the step says why.
# idx_pg_restart_serves_while_owed_builds_wait (#782) is routed the same way for the same reason: its
# subject is the index DDL a restarted engine owes a PostgreSQL TARGET. So is
# idx_pg_open_snapshot_doubles_the_pause (#807): its subject is a CREATE INDEX CONCURRENTLY on one that
# waits for an older snapshot. And so is idx_pg_first_build_waits_for_no_stranger (#819): its subject
# is the index build of a FIRST build on a PostgreSQL TARGET — the statements the new shadow table
# receives while an unrelated transaction holds an older snapshot — and a MySQL cell has no PostgreSQL
# server for it at all, so there it could only print a SKIP that STRICT=idx_ turns red. And so is
# idx_pg_late_dup_killed_build_is_not_a_failure (#809): its subject is the `42P07` a
# `CREATE INDEX CONCURRENTLY` meets when the build an engine that died left finished the index first
# on the TARGET, which needs a PostgreSQL server to be answered at all.
#
# The row of #845 below (2026-12-19) is the regression of a production incident, named for that
# reason. With the source unreachable the flush's first act is its visibility fence, so every turn of
# the loop ended in one refused connect and one `source database still unreachable` WARN: the report
# measured 2 949 of them in 33 s on mysql84 (589 in one second) and 521 in 23 s on mariadb1011, two
# lines per attempt there because `retry_src`'s ladder was restarted by the next flush. The case
# reproduces it on those two flavors and costs seconds — its window is thirty rows reaching the
# binlog reader, never a clock. Shard B runs the whole `regressions` binary on every cell flavor, and
# the case has no skip path (its fault is a port of its own: no external service, no opt-in), so it
# runs in every cell already; what the name buys is that the catch-all is no longer its only claim.
# `skips()` drops a leg from the cells only when another job's units cover it, so a row that names
# `cells` is one a shard rebalance or a filter has to move deliberately rather than drop by accident —
# the difference between a regression that outlives its author's shard table and one that quietly
# stops running.
#
# The six XA writer tests of #575 (soak_xa_: the retried XAER_DUPID collision, the same collision
# under an id a live session still holds, the mid-XA crash, the writer-start sweep, the privilege
# contract that provisions it, and #1079's sweep-race gate
# `soak_xa_sweep_cannot_roll_back_a_live_branch`) are a `soak` leg, not the binary's `* cells` default: no cell runs the
# soak binary (the two bounded soaks are the soak-pr job's steps by name), and the third step of that
# job — ci.yml "soak XA writer legs (#575)" — is where the XA privilege contract is pinned on the
# live server. Measured on the grid's own images (`tmp/lv-worker-fix-575-gate-probe.sh`): MySQL from
# 8.0.29 gates `XA RECOVER` on the dynamic XA_RECOVER_ADMIN and refuses with `ERROR 1401 (XAE03):
# XAER_RMERR`, while MariaDB 10.11.20 answers it even with RELOAD *and* SUPER revoked — so the
# privilege leg claims no gate for MariaDB instead of implying one. There the sweep test SKIPS and
# the privilege test FAILS by name when the account lacks it, and the step's
# LAZYVIEW_TEST_STRICT=soak_xa_ (#407) turns that skip red, so a provisioning change that drops the
# privilege can never read green.
LEGS='
lib                 *                                               base
lib                 target::postgres::connect::tests::the_target_floor_refuses_16_and_accepts_17  base pg
lib                 target::postgres::connect::tests::verify_full_  pgall
lib                 target::postgres::live::                        pg
lib                 scale_check::                               none the nightly report of the dedup core: the scale job of .github/workflows/nightly.yml measures it in release, advisory and never on a pull request, and the debug lib steps of ci.yml filter it out
lazyview            *                                               base
regressions         reg_multi_target_with_one_down                  cells multi
regressions         reg_unreachable_source_lets_the_flush_sleep     cells
targets             targets_                                        cells multi
targets             targets_pg_                                     pg pgall
chaos               *                                               -
chaos               chaos_                                          chaos
chaos               selftest_toxi_                                  chaos
chaos               chaos_tgt_pg_                                   pgall
chaos               common::                                        none tests/common unit tests, compiled into every suite: the cells run them in all the others
chaos_recovery      m3_connection_crash_mid_flush                   chaos
chaos_recovery      m1_kill_with_a_mysql_and_a_postgresql_target    pgall
soak                soak_smoke_30m                                  soak soak30
soak                soak_source_pause                               soak
soak                soak_xa_                                        soak
soak                soak_long                                       none the local release gate, scripts/soak.sh long (#424)
pgsrc_meta_ddl      pgsrc_meta_ddl_                                     pg
pgsrc_meta_twin     pgsrc_meta_twin_matches_mysql_field_by_field      pg
pgsrc_meta_twin     pgsrc_meta_twin_touch_refreshed_respects_the_epoch_fence pg
pgsrc_meta_twin     pgsrc_meta_twin_engine_setup_run_builds_its_store_on_postgres pg
binlog_stream       *                                               cells cluster
failover_source     failover_purged_past_stops                    own
failover_source     failover_async_                    cluster
failover_source     failover_endpoint_                    cluster
failover_source     failover_galera_                    cluster
failover_source     failover_pxc_                    cluster
failover_source     failover_gr_                    cluster
failover_source     *                                               cells cluster
read_endpoint       *                                               cluster
otel_off_free       *                                               base cells
public_surface      *                                               base
interface_contract  *                                               base
json_table          json_table_subquery_tracks_its_argument_table     cells
indexes             idx_pg_concurrently_invalid_swept               pg pgall
indexes             idx_pg_interrupted_index_build_converges_after_restart  pg pgall
indexes             idx_pg_restart_serves_while_owed_builds_wait    pg pgall
indexes             idx_pg_open_snapshot_doubles_the_pause          pg pgall
indexes             idx_pg_index_ddl_lock_wait_does_not_stall_writes  pg pgall
indexes             idx_pg_first_build_waits_for_no_stranger        pg pgall
indexes             idx_pg_late_dup_killed_build_is_not_a_failure   pg pgall
tls_harness         harness_pg_tls_                                 pgall
tls_harness         harness_mysql_                                  pgall
tls_harness         common::                                        none tests/common unit tests, compiled into this suite too: the cells run them in the other binaries, and this step names only the six harness cases
tls_harness         *                                               -
xa                  xa_shed_rows_on_a_postgres_target_are_repaid_by_the_unit_sweep  pg
bench_throughput    bench_throughput_pg_target                                          pg
exclusive             exclusive_tgt_pg_target_server_restart_is_not_fatal                 pgall
efficiency          efficiency_                                                          cells pg
supervisor          sup_                                                    cells pg
health                lag_grows_while_the_reader_is_held                            cells pg
health                lag_reports_the_gap_after_a_restart                           cells pg
health                alert_rules_behind_source_and_paused_reader                   cells pg
view_stats            view_stats_balance_follows_a_postgres_target                  pg
'

# Tests whose SQL is accepted only by MariaDB. ci-shard-d.sh calls skips() with
# LV_MATRIX_GROUP set: filter these out of MySQL-only and mixed-family cells instead of
# making the test print SKIP. The mariadb, advisory and supervisor-off groups contain
# only MariaDB servers and keep the test.
MARIADB_ONLY='
json_table json_table_subquery_tracks_its_argument_table
'

# ---- the cell shards (balanced on measured per-binary times: tmp/out/lvsuper/ci-time/mysql84.log) ----
#   a health | b regressions | c migration bench_throughput supervisor | excl exclusive (looped per
#   flavor) | own: run by shard d in a step of their own, so shard d's catch-all never takes them
#   (ddl: once per flavor; indexes: its own gated step on tests/indexes-known-red.txt, #278) |
#   d: every other suite whose tests the cells run | chaos: the chaos cells
SHARDS='
a      health
b      regressions
c      migration bench_throughput supervisor
excl   exclusive
own    ddl indexes
chaos  chaos
'

# ---- flavors (host ports from docker-compose.test.yml) ----------------------------------------------
MYSQL="mysql80:33080 mysql84:33084 mysql97:33097 mysql2610:33261 percona84:33184 percona97:33197"
MARIA="mariadb106:33106 mariadb1011:33111 mariadb114:33114 mariadb118:33118 mariadb123:33123 mariadb130:33130 mariadb131:33131"
ADV="mariadb132-pre:33132"
LTS="mysql97:33097 percona97:33197 mariadb123:33123"
SUPOFF="mariadb1011:33111"
CHAOS2="mysql84:33084 mariadb1011:33111"
SOAK_FLAVORS="mysql84 mariadb1011"   # soak-pr and soak-smoke matrices (checked against ci.yml)
UNITS="none base lts slow groups supoff chaos2 chaos soak soak30 pg pgall pgsrc multi e2e cluster full own"

# MYSQL and MARIA are the blocking source matrix; ADV is the advisory pre-release set.
blocking_dsns() {
  local server flavor port
  local out=()
  for server in $MYSQL $MARIA; do
    flavor=${server%%:*}
    port=${server##*:}
    out+=("$flavor=mysql://lv:lv@127.0.0.1:$port/lvtest")
  done
  (IFS=,; printf '%s\n' "${out[*]}")
}

# ci.yml job ids per unit: the jobs that run a leg's tests (checked against ci.yml's invocations).
# `lint` is one of base's jobs because it runs a filtered lib test of its own (the copy-set guard
# under the embedder's serde_json features, #315); unit tests and the feature builds are the others.
unit_job_ids() {
  case $1 in
    base) echo "unit features nodefault lint golden-plans";; cells|chaos|chaos2|lts|groups|supoff|own) echo integration;;
    multi) echo integration-multi;; pg) echo integration-pg;; pgall) echo "integration-pg integration-pg-multi";;
    pgsrc) echo integration-pgsrc;; soak) echo soak-pr;; soak30) echo soak-smoke;;
    cluster) echo "failover-async galera114 pxc84 gr84 gr84-mp galera114-rsu";; *) echo "";;
  esac
}

die() { echo "ci-cells: $*" >&2; exit 2; }
# The MAP rules the leg files carry: every PGSRC_PATHS entry of every marked file of
# scripts/pgsrc-legs.d/ (with the file's PGSRC_PATH_UNITS, default base lts pgsrc) becomes a rule,
# first file wins per path. A new PostgreSQL-source PR adds ONE file there and touches no shared
# list -- neither the LEGS table nor these MAP rows (the deleted-row proof sits in self_test).
pgsrc_rules_table() {
  local f
  for f in scripts/pgsrc-legs.d/*.sh; do
    [ -f "$f" ] || continue
    head -n 8 "$f" | grep -qE '^# ci-run-block:[[:space:]]+integration-pgsrc([[:space:]]|$)' || continue
    awk -v OFS=' ' '
      function emit(line,   n, w, i) {
        gsub(/^"|"$/, "", line); gsub(/^[[:space:]]+|[[:space:]]+$/, "", line)
        n = split(line, w, /[[:space:]]+/)
        for (i = 1; i <= n; i++) if (w[i] != "") print w[i], (u == "" ? "base lts pgsrc" : u)
      }
      /^PGSRC_PATH_UNITS="/ { u = $0; sub(/^PGSRC_PATH_UNITS="/, "", u); sub(/"$/, "", u); next }
      /^PGSRC_PATHS=\(/ {
        line = $0; sub(/^PGSRC_PATHS=\(/, "", line)
        if (line ~ /\)/) { sub(/\).*/, "", line); emit(line); done = 1; next }
        inpaths = 1; next
      }
      inpaths && !done { if (/^\)/) { inpaths = 0; next } emit($0) }
    ' "$f"
  done | awk '!seen[$1]++'
}
rules() { pgsrc_rules_table; printf '%s\n' "$MAP" | sed -e 's/#.*//' -e '/^[[:space:]]*$/d'; }

# The pinned leg set, READ FROM THE RUNNER: the PGSRC_LEGS_PINNED array of scripts/ci-pgsrc-legs.sh,
# one name per line. This self-test used to keep its own copy of these names, and a second copy of a
# list is a second place for a leg to be lost from and a second file for every PostgreSQL PR to edit --
# two wrapped paragraphs that reflow whenever anyone adds a leg, which is what made every such PR
# conflict with every other one. It is still a PIN, not a mirror, because the teeth are here and they
# read the DIRECTORY: a pinned name with no leg file is an error, a leg file with no pinned name is an
# error, and scripts/ci-pgsrc-legs.sh --check has to report this same set again from its own side. A leg
# therefore leaves the contract only by deleting its file *AND* its line in scripts/ci-pgsrc-legs.sh --
# one explicit change one reviewer sees in one file -- and never through the shape this had, where a
# merge that resolved one copy and not the other moved the contract quietly. What the pin rests on is a
# list reviewed as data in the diff, and a list that exists once.
#
# The read is textual because sourcing the runner would RUN it. A line counts as a name only when it is
# one bare word between the parentheses, so a comment or a stray token is never read as a leg; a
# renamed, emptied or reformatted list (two names on one line, say) reads as FEWER legs, which the "a
# leg file with no pinned name" case below turns red rather than green -- a pin that stops reading
# fails, it never passes.
pgsrc_pinned_names() {
  awk '
    !pin && /^PGSRC_LEGS_PINNED=\(/ { pin = 1; next }
    pin && /^\)/ { exit }
    pin && /^[[:space:]]*[A-Za-z0-9][A-Za-z0-9._-]*[[:space:]]*$/ {
      gsub(/^[[:space:]]+|[[:space:]]+$/, ""); print }
  ' scripts/ci-pgsrc-legs.sh
}

# The LEGS rows of the PostgreSQL-as-source job, read from scripts/pgsrc-legs.d/ (one file per leg,
# the same files scripts/ci-pgsrc-legs.sh runs and scripts/named-flakes-check.sh reads). A row is
# the file's PGSRC_LEGS when it declares them (a filter that is a module, not a test name), else
# one row per test name of its PGSRC_CMD with the file's PGSRC_UNITS. The file is only read when
# its header carries the `# ci-run-block: integration-pgsrc` marker -- the same line step_scripts()
# below uses to attribute its invocations -- so a leg file cannot be in the map and out of the job,
# and self-test rule 3a fails when the directory stops being read at all.
pgsrc_legs_table() {
  local f
  for f in scripts/pgsrc-legs.d/*.sh; do
    [ -f "$f" ] || continue
    head -n 8 "$f" | grep -qE '^# ci-run-block:[[:space:]]+integration-pgsrc([[:space:]]|$)' || continue
    awk '
      /^PGSRC_UNITS="/ { u = $0; sub(/^PGSRC_UNITS="/, "", u); sub(/"$/, "", u) }
      /^PGSRC_CMD="/ {
        line = $0; sub(/^PGSRC_CMD="/, "", line); sub(/"$/, "", line)
        n = split(line, w, /[[:space:]]+/)
        dd = 0; ex = 0
        for (i = 1; i <= n; i++) {
          if (i <= 2) continue                                    # the runner and the manifest
          if (w[i] == "--") { dd = 1; continue }
          if (!dd) { if (bin == "" && w[i] !~ /^-/ && w[i] != "") bin = w[i]; continue }
          if (w[i] == "--exact") { ex = 1; continue }
          # the documented value ends with a space before its closing quote, and split() on whitespace
          # hands that trailing space back as one empty token: an empty name printed a leg row with no
          # filter, which is the shape rule 2 of the self-test died on ("uu[0]: unbound variable").
          if (ex && w[i] !~ /^-/ && w[i] != "") names[++nn] = w[i]
        }
        next
      }
      /^PGSRC_LEGS=\(/ { inlegs = 1; next }
      inlegs && /^\)/ { inlegs = 0; next }
      inlegs && /^  "/ { r = $0; sub(/^  "/, "", r); sub(/"$/, "", r); rows[++nr] = r; next }
      END {
        if (nr) { for (i = 1; i <= nr; i++) print rows[i] }
        else for (i = 1; i <= nn; i++) print bin, names[i], (u == "" ? "pgsrc" : u)
      }
    ' "$f"
  done
  return 0
}

legs() {
  printf '%s\n' "$LEGS" | sed -e '/^[[:space:]]*$/d'
  pgsrc_legs_table
  [ -f tests/harness-children.txt ] && awk '$1 !~ /^#/ && NF >= 2 { print $1, $2, "child" }' tests/harness-children.txt
  return 0
}

# the first rule a path matches: "<glob> <units...>", empty when none does
rule_of() {
  local p=$1 g u
  while read -r g u; do
    # shellcheck disable=SC2053 # the glob is the pattern
    if [[ $p == $g ]]; then echo "$g $u"; return; fi
  done < <(rules)
}

# the units of a set of paths, normalized: full alone; groups replaces lts and slow; chaos replaces chaos2
normalize() {
  local u=" $* " out=()
  case $u in *" full "*) echo full; return;; esac
  case $u in *" groups "*) u=${u/ lts / }; u=${u/ slow / };; esac
  case $u in *" chaos "*) u=${u/ chaos2 / };; esac
  for x in $UNITS; do case $u in *" $x "*) out+=("$x");; esac; done
  [ ${#out[@]} -gt 1 ] && out=("${out[@]/none}")
  echo ${out[@]+"${out[@]}"}
}

select_units() { # paths as args, else stdin
  local all=() p r
  if [ $# -eq 0 ]; then mapfile -t all; else all=("$@"); fi
  local got=() ru=()
  for p in ${all[@]+"${all[@]}"}; do
    [ -n "$p" ] || continue
    r=$(rule_of "$p")
    if [ -z "$r" ]; then got+=(full); else read -ra ru <<<"${r#* }"; got+=("${ru[@]}"); fi
  done
  [ ${#got[@]} -gt 0 ] || got=(none)
  normalize "${got[@]}"
}

# The main-push prose boundary is deliberately narrower than the map's general `none` unit:
# docs/**, README.md and other Markdown outside the CI-controlled directories. LICENSE and every
# other non-Markdown path keep the full main verification. Each path must also select `none` by
# the same first-match map used for a pull request.
prose_only() { # paths on stdin
  local p r
  while IFS= read -r p; do
    [ -n "$p" ] || continue
    case $p in
      docs/*) ;;
      .github/*|scripts/*) return 1;;
      *.md) ;;
      *) return 1;;
    esac
    r=$(rule_of "$p")
    [ "${r#* }" = none ] || return 1
  done
  return 0
}

# Does this set of units run <unit>? `full` is the union of every unit, so it answers every question
# yes. That is right for a question that only ADDS jobs (--jobs, the cells of one unit), and wrong for
# a question asked to EXCLUDE something -- which is why the groups side of the latest-LTS test below
# asks has_unit instead.
has() { case " $1 " in *" $2 "*|*" full "*) return 0;; esac; return 1; }  # <units> <unit>
# The same question, literal: only a unit named in the set counts, `full` does not answer it. The
# latest-LTS cells need it (lv-super's ruling 2026-12-06, the owner's maximum-coverage and green-main
# rules: main and the nightly MUST run the latest-lts tier). `groups` replaces lts -- the mysql and
# mariadb group cells already cover mysql97, percona97 and mariadb123 with every test -- so a set that
# names groups gets no latest-LTS cells of its own. With `has` on that side, a `full` set answered yes
# to groups too and the `! groups` cancelled the tier: every push to main, every nightly, every ci:full
# run and every PR whose paths select full ran the group cells and no latest-LTS cell at all. Rule 10
# pins both halves.
has_unit() { case " $1 " in *" $2 "*) return 0;; esac; return 1; }  # <units> <unit>, literal only

cells_json() { # units...
  local u=" $* " f=false
  case $u in *" full "*) f=true;; esac
  jq -nc --argjson full "$f" \
    --argjson lts "$(has "$*" lts && ! has_unit "$*" groups && echo true || echo false)" \
    --argjson slow "$(has "$*" slow && echo true || echo false)" \
    --argjson groups "$(has "$*" groups && echo true || echo false)" \
    --argjson supoff "$(has "$*" supoff && echo true || echo false)" \
    --argjson chaos "$(has "$*" chaos && echo true || echo false)" \
    --argjson chaos2 "$(has "$*" chaos2 && echo true || echo false)" \
    --arg mysql "$MYSQL" --arg maria "$MARIA" --arg adv "$ADV" --arg ltsf "$LTS" --arg sup "$SUPOFF" --arg c2 "$CHAOS2" '
    def cells($g; $servers; $adv; $sup; $withE; $t):
      ([["A","a"],["B","b"],["C","c"],["D","d"]] + (if $withE then [["E","excl"]] else [] end))
      | map({group:$g, servers:$servers, shard:.[0], run:.[1], advisory:$adv, tier:$t}
            + (if $sup != "" then {supervisor:$sup} else {} end)
            + (if .[1] == "d" and ($withE | not) then {exclusive:true} else {} end));
    def chaos($g; $servers; $adv; $shard; $timeout):
      {group:$g, servers:$servers, shard:$shard, run:"chaos",
       advisory:$adv, tier:"all", chaos_server:($servers | split(" ") | .[0]),
       chaos_timeout:$timeout};
    def chaos_cells($g; $cells; $adv):
      [$cells[] | chaos($g; .servers; $adv; .shard; .timeout)];
      (if $lts then cells("latest-lts"; $ltsf; false; ""; true; (if $slow then "all" else "fast" end)) else [] end)
    + (if $groups then cells("mysql"; $mysql; false; ""; true; "all") + cells("mariadb"; $maria; false; ""; true; "all") else [] end)
    + (if $full then cells("advisory"; $adv; true; ""; false; "all") else [] end)
    + (if $supoff then cells("supervisor-off"; $sup; false; "off"; false; "all") else [] end)
    + (if $chaos then
         chaos_cells("mysql"; [
           {servers:"mysql84:33084 percona84:33184", shard:"CHAOS-mysql-1", timeout:43},
           {servers:"mysql97:33097 mysql2610:33261", shard:"CHAOS-mysql-2", timeout:43},
           {servers:"percona97:33197 mysql80:33080", shard:"CHAOS-mysql-3", timeout:43}
         ]; false)
         + chaos_cells("mariadb"; [
           {servers:"mariadb131:33131", shard:"CHAOS-mariadb-1", timeout:24},
           {servers:"mariadb106:33106 mariadb118:33118", shard:"CHAOS-mariadb-2", timeout:41},
           {servers:"mariadb123:33123 mariadb114:33114", shard:"CHAOS-mariadb-3", timeout:41},
           {servers:"mariadb130:33130 mariadb1011:33111", shard:"CHAOS-mariadb-4", timeout:41}
         ]; false)
       elif $chaos2 then [chaos("chaos2"; $c2; false; "CHAOS-chaos2"; 43)] else [] end)
    + (if $full then [chaos("advisory"; $adv; true; "CHAOS-advisory"; 24)] else [] end)
    + (if $supoff then [chaos("supervisor-off"; $sup; false; "CHAOS-supervisor-off"; 24) + {supervisor:"off"}] else [] end)'
}

# the `name:` of a job (plain names; the matrix jobs are rendered below). The awks read to the
# end: an early exit would SIGPIPE `git show` and fail the pipeline under pipefail.
CI_YML=.github/workflows/ci.yml
# #327: the nightly's jobs -- `soak-smoke`, its `soak-proved` guard (#717), `gr84-mp`, `galera114-rsu` --
# live in soak.yml, the graph nightly.yml calls, because a called reusable workflow's WHOLE graph is
# checked against the caller's permission ceiling, and ci.yml's graph carries the publishing
# `image`/`release` jobs. The map here is still the one definition of what CI runs, so the name and
# invocation readers cover BOTH files: a check name of the nightly's smoke is as much this map's as a
# check name of `integration`. That is exactly why the list has to be COMPLETE: `job_name` reads both
# files, so an id missing here is answered by a same-named job ANYWHERE (rule 9's --names cannot see the
# difference), and rule 6's loop here refuses these ids in ci.yml only for the ids it holds. `soak-proved`
# joined it for #717: deleting it from soak.yml and adding a stub that prints ok to ci.yml was otherwise
# invisible to the self-test -- the nightly loses its guard and the map still prints ok.
SOAK_YML=.github/workflows/soak.yml
NIGHTLY_JOBS=" soak-smoke soak-proved gr84-mp galera114-rsu "   # job ids that live in $SOAK_YML, not in $CI_YML
yml_text() { local f=$1; if [ -n "${CI_REF:-}" ]; then git show "$CI_REF:$f"; else cat "$f"; fi; }
ci_text() { yml_text "$CI_YML"; }
# soak.yml at CI_REF may not exist yet (--required asks a branch that predates #327): an empty answer is
# the truth there -- that ref has no nightly jobs -- and `--required` still prints ci.yml's checks.
soak_text() { if [ -n "${CI_REF:-}" ]; then git show "$CI_REF:$SOAK_YML" 2>/dev/null || true; else cat "$SOAK_YML"; fi; }
jobs_text() { ci_text; soak_text; }
yml_of_job() { case $NIGHTLY_JOBS in *" $1 "*) echo "$SOAK_YML";; *) echo "$CI_YML";; esac; }
job_name() {
  jobs_text | awk -v id="$1" '
    done { next }
    $0 ~ "^  " id ":[[:space:]]*$" { inj = 1; next }
    inj && /^  [^ #]/ { done = 1; next }
    inj && /^    name:/ { sub(/^    name:[[:space:]]*/, ""); gsub(/^"|"$/, ""); print; done = 1 }'
}
features_of() { ci_text | awk '!done && /^    name: optional features/ { f = 1 } !done && f && /features: \[/ { sub(/.*features: \[/, ""); sub(/\].*/, ""); gsub(/,/, " "); print; done = 1 }'; }

# The check names of the 30-minute smoke (soak.yml's `soak-smoke`, #327). No run of ci.yml gets it, so
# it is never a line of `jobs_of` (its rule 6 fails a pull request that runs it) -- scripts/ci-cover.sh
# and `--explain` ask for it by name, and rule 4 pins the names against the matrix in soak.yml.
soak30_names() { for f in $SOAK_FLAVORS; do echo "soak smoke ($f)"; done; }

jobs_of() { # units... -> check names, one per line (advisory ones included, marked by their name)
  local u="$*" f
  if [ "$u" = none ] || [ -z "$u" ]; then
    printf '%s\n' "$(job_name scope)" "$(job_name lint)" "$(job_name unit)" "$(job_name golden-plans)" "$(job_name ci-ok)"; return
  fi
  for j in scope lint helm unit golden-plans deny nodefault build-tests ci-ok; do job_name "$j"; done
  for f in $(features_of); do echo "optional features ($f)"; done
  cells_json $u | jq -r '.[] | "integration (\(.group) group, shard \(.shard)\(if .supervisor then ", supervisor \(.supervisor)" else "" end)\(if .advisory then ", advisory" else "" end))"'
  has "$u" multi && job_name integration-multi
  { has "$u" pg || has "$u" pgall; } && job_name integration-pg
  has "$u" pgall && job_name integration-pg-multi
  has "$u" pgsrc && job_name integration-pgsrc
  has "$u" e2e && { job_name e2e; job_name scan-image; }
  if has "$u" cluster; then for j in failover-async galera114 pxc84 gr84; do job_name "$j"; done; fi
  has "$u" soak && for f in $SOAK_FLAVORS; do echo "soak smoke ($f, bounded 5 min)"; done
  # No soak30 line here on purpose (`--jobs` and `--required` print a PULL REQUEST's checks): the
  # 30-minute smoke is not one. self_test rule 6 fails if a line like this comes back.
  return 0
}

diff_paths() { # base head -> changed paths
  git diff --name-only "$(git merge-base "$1" "$2")" "$2"
}

# ---- the legs, as data ------------------------------------------------------------------------------
logical_map_file() { printf '%s\n' "${CI_TEST_BIN_MAP:-scripts/ci-test-bin-map.map}"; }
suites() {
  local map
  map=$(logical_map_file)
  if [ -f "$map" ]; then
    awk -F'\t' '$1 != "" && $1 != "lib" && $1 != "lazyview" && $1 !~ /^#/ { print $1 }' "$map"
  else
    for f in tests/*.rs; do f=${f#tests/}; echo "${f%.rs}"; done
  fi
}
suite_source() {
  local suite=$1 map
  map=$(logical_map_file)
  if [ -f "$map" ]; then
    awk -F'\t' -v s="$suite" '$1 == s { if (NF >= 4 && $4 != "") print $4; else print "tests/" s ".rs"; exit }' "$map"
  else
    printf 'tests/%s.rs\n' "$suite"
  fi
}
shard_of() { printf '%s\n' "$SHARDS" | awk -v r="$1" '$1 == r { $1 = ""; sub(/^ /, ""); print }'; }
# units of the `*` leg of a binary (explicit, else the default `cells`)
star_units() {
  local u; u=$(legs | awk -v b="$1" '$1 == b && $2 == "*" { $1 = ""; $2 = ""; sub(/^  /, ""); print; f = 1; exit } END { if (!f) print "cells" }')
  [ "$u" = - ] && u=""
  echo "$u"
}
# the suites whose legs name a unit (for --explain, so its binary lists cannot drift from LEGS: the
# pgsrc line used to name pgsrc_replication by hand and #482's transport suite was not in it)
bins_of_unit() {
  legs | awk -v u="$1" '$1 != "lib" && $1 != "lazyview" && $2 != "*" {
           for (i = 3; i <= NF; i++) if ($i == u) { printf "%s%s", (n++ ? " + " : ""), $1; break } }'
}
binaries() { # run -> suites
  case $1 in
    a|b|c|excl|own|chaos) shard_of "$1";;
    d)
      local named; named=" $(printf '%s\n' "$SHARDS" | awk 'NF { $1 = ""; print }' | tr '\n' ' ') "
      local out=() s
      for s in $(suites); do
        case $named in *" $s "*) continue;; esac
        case " $(star_units "$s") " in *" cells "*) out+=("$s");; esac
      done
      echo "${out[*]}";;
    *) die "--binaries: unknown shard '$1' (a b c d excl chaos)";;
  esac
}
cell_suites() { echo "$(binaries a) $(binaries b) $(binaries c) $(binaries excl) $(binaries own) $(binaries d)"; }

# ---- the test-binary archives: one per job group, test-bins-<group> (scripts/ci-pack-bins.sh) -------
# The integration cells group by run (SHARDS); every other job's suites are its own ci-run-binaries.sh lines.
CELL_RUNS="a b c d excl chaos"
ARCHIVE_JOBS="unit golden-plans cluster integration-multi integration-pg integration-pg-multi integration-pgsrc soak-pr"
cell_archive() { # run -> the suites the integration cells of that run exec
  case $1 in
    a|b|c|excl) binaries "$1";;
    d) echo "$(binaries d) $(binaries own) $(binaries excl)";;   # + own (ddl, indexes), exclusive (matrix.exclusive)
    chaos) echo "$(binaries chaos) chaos_recovery";;   # + the step "recovery kills (chaos_recovery)"
    *) die "cell_archive: unknown run '$1' ($CELL_RUNS)";;
  esac
}
job_archive() { # job id [invocations()] -> the suites its steps exec from the artifact
  case $1 in
    golden-plans) echo lib;;   # reads the lib manifest line itself
    cluster) awk -F'\t' '$1 ~ /^(failover-async|galera114|pxc84|gr84)$/ && $7 == "run" { print $2 }' <<<"${2:-$(invocations)}" | sort -u | tr '\n' ' ' | sed 's/ $//';;
    *) awk -F'\t' -v j="$1" '$1 == j && $7 == "run" { print $2 }' <<<"${2:-$(invocations)}" | sort -u | tr '\n' ' ' | sed 's/ $//';;
  esac
}
bin_groups() { # "<group>\t<suite> <suite>...", one line per archive build-tests packs
  local r j inv
  inv=$(invocations)
  for r in $CELL_RUNS; do
    printf 'integration-%s\t%s\n' "$r" "$(cell_archive "$r" | tr ' ' '\n' | grep . | sort -u | tr '\n' ' ' | sed 's/ $//')"
  done
  for j in $ARCHIVE_JOBS; do printf '%s\t%s\n' "$j" "$(job_archive "$j" "$inv")"; done
}

# The build artifact carries the logical name, the physical executable, the module prefix that
# turns an old logical test name into its libtest name, and every archive containing the suite.
# A two-column manifest is the current 1:1 map; a four-column one can already describe a moved
# suite. CI_BIN_GROUPS is the already-computed bin-groups file, so the build does not parse the
# workflow twice while its background inventory is still being written.
suite_map() {
  local manifest=$1 artifact=${2:-} groups
  if [ -n "${CI_BIN_GROUPS:-}" ]; then groups=$(cat "$CI_BIN_GROUPS"); else groups=$(bin_groups); fi
  if [ -z "$artifact" ]; then
    awk -F'\t' -v groups="$groups" '
      BEGIN {
        n = split(groups, rows, /\n/)
        for (i = 1; i <= n; i++) {
          if (rows[i] !~ /\t/) continue
          split(rows[i], f, "\t")
          m = split(f[2], ss, /[ ]+/)
          for (j = 1; j <= m; j++) if (ss[j] != "") {
            archive[ss[j]] = archive[ss[j]] (archive[ss[j]] == "" ? "" : " ") f[1]
          }
        }
      }
      NF >= 2 && $1 != "" {
        prefix = (NF >= 3 && $3 != "" && $3 != "-") ? $3 : "-"
        g = archive[$1]
        print $1 "\t" $2 "\t" prefix "\t" (g == "" ? "-" : g)
      }
    ' "$manifest"
    return
  fi
  [ -f "$manifest" ] && [ -f "$artifact" ] || { echo "ci-cells: map or artifact manifest is missing" >&2; return 2; }
  awk -F'\t' -v map="$manifest" -v groups="$groups" '
    function fail(message) { print "ci-cells: " message > "/dev/stderr"; bad = 1 }
    BEGIN {
      n = split(groups, rows, /\n/)
      for (i = 1; i <= n; i++) {
        if (rows[i] !~ /\t/) continue
        split(rows[i], f, "\t")
        m = split(f[2], ss, /[ ]+/)
        for (j = 1; j <= m; j++) if (ss[j] != "") {
          archive[ss[j]] = archive[ss[j]] (archive[ss[j]] == "" ? "" : " ") f[1]
        }
      }
    }
    FILENAME == map {
      if ($1 == "" || $1 ~ /^#/) next
      if (NF < 2) { fail("invalid logical map row: " $0); next }
      if ($1 in map_physical) { fail("logical suite " $1 " occurs more than once in " map); next }
      map_physical[$1] = $2
      map_prefix[$1] = (NF >= 3 && $3 != "" && $3 != "-") ? $3 : "-"
      map_order[++map_count] = $1
      physical_seen[$2] = 1
      next
    }
    $1 != "" && $2 != "" {
      if ($1 in artifact_exe && artifact_exe[$1] != $2) {
        fail("physical target " $1 " has more than one executable in " artifact)
        next
      }
      artifact_exe[$1] = $2
    }
    END {
      for (target in artifact_exe) if (!(target in physical_seen)) {
        fail("physical target " target " is missing from the logical map " map)
      }
      for (i = 1; i <= map_count; i++) {
        logical = map_order[i]
        physical = map_physical[logical]
        if (!(physical in artifact_exe)) {
          fail("logical suite " logical " names physical target " physical ", which is not in " artifact)
          continue
        }
        g = archive[logical]
        print logical "\t" artifact_exe[physical] "\t" map_prefix[logical] "\t" (g == "" ? "-" : g)
      }
      if (bad) exit 1
    }
  ' "$manifest" "$artifact"
}
skips() { # the filters of the cells' suites that another job or family cannot run
  local cs; cs=" $(cell_suites) "
  legs | while read -r b t u; do
    [ "$t" != "*" ] || continue
    case $cs in *" $b "*) ;; *) continue;; esac
    case " $u " in *" cells "*|" child ") continue;; esac
    printf -- '--skip %s ' "$t"
  done
  # The group is present in the shard-D environment. Do not silently turn an unsupported
  # definition into a passing test on a MySQL or mixed-family cell; libtest filters it out.
  if [ -n "${LV_MATRIX_GROUP:-}" ]; then
    case "$LV_MATRIX_GROUP" in
      mariadb|advisory|supervisor-off) ;;
      *)
        while read -r b t; do
          [ -n "$b" ] || continue
          case $cs in *" $b "*) printf -- '--skip %s ' "$t";; esac
        done <<< "$MARIADB_ONLY"
        ;;
    esac
  fi
  echo
}

# ---- the scope job ------------------------------------------------------------------------------------
scope() {
  # `soak30` is the ONE key this function can never turn on, and self_test rule 6 pins it for every
  # event: the 30-minute smoke is `.github/workflows/soak.yml`'s `soak-smoke` job (#327), a job of no
  # run of ci.yml. It stays an output because the run's own summary says, in every run, that the smoke
  # is not part of it and where it lives.
  local ev=${EVENT:-} draft=${DRAFT:-false} labels=${LABELS:-[]} u files code=true heavy=true full=false soak30=false
  # `selected` is true when this run is asked to prove the PATH-SELECTED required set -- the set a ready
  # pull request runs -- rather than the cheap draft base set or the comprehensive ci:full set. Two ways
  # to ask for it: a pull request carrying the `ci:selected` label (the lander adds it once the guard
  # PASS marker exists, so the required checks go green on the DRAFT and marking ready reuses them), or a
  # workflow_dispatch with the `selected` input (that label's own trigger, ci-selected-label.yml, and the
  # way to prove a head that will not be pushed again). It is set for a run, not read off a unit set.
  local selected=false
  case $ev in
    pull_request)
      # soak30 stays false for EVERY pull request: ci:full, ci:selected, an unknown path and a diff of
      # the soak's own files included. The 30-minute smoke is soak.yml's nightly job; a branch proves it
      # through nightly.yml's `long_soak` box. ci.yml's old `soak-smoke` if never named
      # pull_request, so a PR that ran it was this map
      # inventing a check main does not have -- and that check's own 3600s cap turned #449's first
      # ready run 46774329279 red on a diff of CI files only. self_test rule 6 keeps it false.
      files=$(cat)
      if jq -e 'index("ci:full")' <<<"$labels" >/dev/null 2>&1; then u=full
      elif jq -e 'index("ci:selected")' <<<"$labels" >/dev/null 2>&1; then
        # The path-selected required set on a DRAFT: the same units a ready pull request of this diff
        # runs, chosen from its files. `ci:full` (asked above) still wins when both labels are present.
        selected=true
        if [ -z "$files" ]; then
          echo "::warning title=run scope::ci:selected but the PR's file list is unavailable, so this run takes the full set instead of guessing" >&2
          u=full
        else u=$(select_units <<<"$files"); fi
      elif [ -z "$files" ]; then
        echo "::warning title=run scope::the PR's file list is unavailable, so this run takes the full set instead of guessing" >&2
        u=full
      else u=$(select_units <<<"$files"); fi
      ;;
    push)
      # The workflow sets PUSH_PATHS only after checking that BEFORE is an ancestor of SHA and reading
      # BEFORE..SHA. Thus a tag, a first/force-pushed commit, or a failed diff cannot select a small set.
      # A readable main diff selects the prose set only when every changed path does; code keeps full.
      if [ "${PUSH_PATHS:-false}" = true ]; then
        files=$(cat)
        if [ -z "$files" ]; then
          echo "::warning title=run scope::the main push's changed-path list is empty or unavailable, so this run takes the full set" >&2
          u=full
        elif prose_only <<<"$files"; then
          u=none
        else
          u=full
        fi
      else
        u=full
      fi
      ;;
    workflow_dispatch)
      # `selected=true` proves the path-selected set of the PR named by the dispatch, exactly as a ready
      # pull request would -- NOT the comprehensive set, and never the 30-minute soak (rule 6): that is
      # how the lander proves a head as a draft (ci-selected-label.yml dispatches it), so marking the PR
      # ready is covered and costs ~1-2 min. A plain manual dispatch (no `selected`) is the full set of
      # THIS file: a branch with no pull request proves the 30-minute smoke and the two advisory cluster
      # legs through nightly.yml's `long_soak` box (#327), not from here.
      if [ "${SELECTED:-false}" = true ]; then
        selected=true; files=$(cat)
        if [ -z "$files" ]; then
          echo "::warning title=run scope::a selected dispatch with no PR file list falls back to the full set" >&2
          u=full
        else u=$(select_units <<<"$files"); fi
      else u=full; fi
      ;;
    *) die "--scope: EVENT '$ev' is not pull_request, push or workflow_dispatch";;
  esac
  [ "$u" = none ] && { code=false; heavy=false; }
  [ "$u" = full ] && full=true
  # A pull request labelled `ci:full` runs the comprehensive set on EVERY pull_request event, draft
  # included (lv-super, 2026-12-03): the author gets the full proof from the PR's own run, with no
  # separate `gh workflow run` and no second run on the same sha. Before it the draft flag won: the
  # label cleared nothing heavy, so a draft with the label ran lint, helm, unit tests, deny and
  # features only -- and the author dispatched a full run for the same commit. The 30-minute soak is no
  # part of any of these runs (rule 6): it is soak.yml's `soak-smoke`, so `soak30` is false for every
  # event, the manual one included.
  # `ci:selected` (or a selected dispatch) is the same shape on the LIGHTER tier: it keeps the heavy
  # set a draft would otherwise drop, but it runs the PATH-SELECTED cells, not the comprehensive set,
  # and it is never the 30-minute soak. A draft whose run is `selected` keeps its cells; an ordinary
  # draft still drops them (the owner's cheap-WIP rule of 2026-11-26).
  if [ "$draft" = true ] && [ "$full" != true ] && [ "$selected" != true ]; then heavy=false; fi
  local cells='[]' pg=off
  if [ "$heavy" = true ]; then
    cells=$(cells_json $u)
    if has "$u" pgall; then pg=full; elif has "$u" pg; then pg=fast; fi
  fi
  b() { [ "$heavy" = true ] && has "$u" "$1" && echo true || echo false; }
  echo "units=$u"; echo "code=$code"; echo "heavy=$heavy"; echo "full=$full"; echo "cells=$cells"
  echo "pg=$pg"; echo "multi=$(b multi)"; echo "pgsrc=$(b pgsrc)"; echo "e2e=$(b e2e)"
  echo "soak=$(b soak)"; echo "soak30=$soak30"   # soak30 is rule 6's pinned false: soak.yml's smoke is no job of this file (#327)
  echo "cluster=$(b cluster)"
}

# ---- explain ------------------------------------------------------------------------------------------
explain() {
  if [ $# -eq 2 ]; then
    local p r
    echo "routing of $1..$2:"
    while read -r p; do r=$(rule_of "$p"); printf '  %-60s %s\n' "$p" "${r:-(no rule: full)}"; done < <(diff_paths "$1" "$2")
    echo "units: $(diff_paths "$1" "$2" | select_units)"
    echo "required checks:"; required "$1" "$2" | sed 's/^/  /'
    return
  fi
  local strip='s/:[0-9]*//g'
  echo "# What CI runs (generated by scripts/ci-cells.sh --explain)"
  echo
  echo "## By event"
  echo "- pull_request, draft: base (docs-only: none). No server, no container — unless the PR carries \`ci:full\`, which runs the full set draft or not, or \`ci:selected\`, which runs the path-selected required set (the ready set) on the draft, so marking it ready is covered."
  echo "- pull_request, ready: base + the units its paths select (the map below); an unknown path selects full."
  echo "- pull_request labelled ci:full: the full set, WITHOUT the 30-minute soak (no pull request runs it: rule 6 of the self-test)."
  echo "- pull_request labelled ci:selected: the PATH-SELECTED required set (a ready pull request's set) on the DRAFT, WITHOUT the 30-minute soak — the lander's way to prove the head before readying so ready reuses it."
  echo "- workflow_dispatch: the full set of ci.yml, WITHOUT the 30-minute soak (#327): a branch proves the smoke and the two advisory cluster legs with \`gh workflow run nightly.yml --ref <branch> -f long_soak=true\` (the wrapper forwards that box to soak.yml, whose own \`long_soak\` box runs the legs once the file is on the default branch). With the \`selected\` input (ci-selected-label.yml): the PR's path-selected set on the branch head, no soak — the draft proof."
  echo "- push to a tag: the full set, without the soak. A main push with a readable diff runs the prose set only for an all-prose diff; every other main push keeps the full set."
  echo "- schedule (nightly.yml on main): NOT this file at all. nightly.yml calls .github/workflows/soak.yml — its \`soak-smoke\` (the 30-minute smoke on $SOAK_FLAVORS) plus the two advisory cluster legs (#327: the nightly used to call ci.yml, which forced its token ceiling to grant the publish scopes ci.yml's image/release jobs ask for)."
  echo
  echo "## Units: check names, test binaries, flavors"
  echo "- none: $(jobs_of none | paste -sd, - | sed 's/,/, /g')"
  echo "- base: $(jobs_of base | paste -sd, - | sed 's/,/, /g'); binaries: lib, lazyview (lint builds every target; features: lib + bins per feature)"
  echo "- lts: 5 cells, flavors $(echo "$LTS" | sed "$strip"), fast tier (with slow: every test); binaries: a $(binaries a) | b $(binaries b) | c $(binaries c) | d $(binaries d) (+ $(binaries own) each in its own step) | E $(binaries excl) per flavor"
  echo "- groups: 10 cells, mysql group $(echo "$MYSQL" | sed "$strip"), mariadb group $(echo "$MARIA" | sed "$strip"); same shards as lts, every test"
  echo "- supoff: 5 cells, $(echo "$SUPOFF" | sed "$strip") with LAZYVIEW_SUPERVISOR=off: shards A-D (D loops $(binaries excl)) + one chaos cell"
  echo "- chaos2: chaos binary ($(legs | awk '$1=="chaos" && $3=="chaos" {printf "%s%s*", (n++ ? ", " : ""), $2}')) on $(echo "$CHAOS2" | sed "$strip") in one cell"
  echo "- chaos: the same on every blocking flavor ($(echo "$MYSQL $MARIA" | sed "$strip")), in 3 mysql + 4 mariadb bounded cells (at most two flavors each)"
  echo "- soak: soak (soak_smoke_30m bounded to 5 min, then soak_source_pause, 2 min) on $SOAK_FLAVORS — the only soak a pull request runs (ci.yml's \`soak-pr\`)"
  echo "- soak30: soak (soak_smoke_30m, 30 min) on $SOAK_FLAVORS — job \`soak-smoke\` of .github/workflows/soak.yml, the graph nightly.yml calls (#327): never a check of ci.yml, never a pull request's (rule 6)"
  echo "- pg: targets (targets_pg_) with source mysql84 and target pg19; indexes (the PostgreSQL legs of the #278 suite), the PostgreSQL-target leg of the XA rows bound (tests/xa.rs), the nine efficiency_* budgets of tests/efficiency.rs (pg-parity row 7: the same cases the cells run over the MySQL family, run again with the views on the target), the eight both-family legs of the supervisor's own suite (tests/supervisor.rs: sup_hot_units_converge_without_reordering and sup_timed_out_writes_are_fenced, pg-parity row 9, the two dead-target cases of #789, the two late-row cases of #811, the changes a build for one target buffers and the missed version of #846 -- the same cases the cells run over the MySQL family, run again with the views on the target) and the target floor's own lib test on the same pair"
  echo "- pg: targets (targets_pg_) with source mysql84 and target pg19; indexes (the PostgreSQL legs of the #278 suite), the PostgreSQL-target leg of the XA rows bound (tests/xa.rs), the six efficiency_* budgets of tests/efficiency.rs (pg-parity row 7: the same cases the cells run over the MySQL family, run again with the views on the target), the eleven both-family legs of the supervisor's own suite (including the answered-lock-wait and overlapping-chunk cases) (tests/supervisor.rs: sup_hot_units_converge_without_reordering and sup_timed_out_writes_are_fenced, pg-parity row 9, the two dead-target cases of #789, the two late-row cases of #811, the changes a build for one target buffers and the missed version of #846 -- the same cases the cells run over the MySQL family, run again with the views on the target) and the target floor's own lib test on the same pair"
  echo "- pgall: targets (targets_pg_) on pg17-pg19, chaos (chaos_tgt_pg_) on pg17; targets (targets_pg_) for every MySQL-family source x pg17; indexes on pg17"
  echo "- pgsrc: lib (dialect::postgres::tests::, pgsrc::tests::, the floor's two pgsrc::transport::tests:: ones, H1's source::postgres::cursor::tests::) + $(bins_of_unit pgsrc) on pg17-pg19, the floor's own majors"
  echo "- multi: targets (targets_ minus targets_pg_) + regressions (reg_multi_target_with_one_down) on mysql84 + percona97 + mariadb130"
  echo "- e2e: the image (amd64 + arm64 smoke) and docker-compose.example.yml end to end; trivy"
  echo "- cluster: binlog_stream (named tests) on the async pair, Galera 11.4, PXC 8.4, GR 8.4 (the two advisory legs gr84-mp and galera114-rsu are the nightly's, in soak.yml, and no PR runs them)"
  echo "- full: all of the above + the advisory group $(echo "$ADV" | sed "$strip") (cells and chaos, continue-on-error)"
  echo
  echo "## Where every test runs (the legs)"
  echo "Tests of a binary whose name contains the filter run in those units; the cells skip: $(skips)"
  legs | awk '{ u = $3; for (i = 4; i <= NF; i++) u = u " " $i; printf "- %s %s: %s\n", $1, $2, u }'
  echo "- every other suite (shard d): cells"
  echo
  echo "## Paths -> units (first match wins; no match = full)"
  rules | awk '{ g = $1; $1 = ""; printf "- %s:%s\n", g, $0 }'
}

required() { # base head -> blocking check names of a ready, unlabelled PR
  local u; u=$(diff_paths "$1" "$2" | select_units)
  CI_REF=$2 jobs_of $u | grep -v ', advisory)$' | sort -u
}

# Every run of a test binary in the CI files:
# "<job id>\t<binary>\t<exact 0|1>\t<filters>\t<skips>\t<step label>", one line per binary of each
# `scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv ...` or `cargo test ...` command (continuation
# lines joined; names held in shell variables, like the cells' own shard list, are not read: the cells
# are checked through --binaries and --skips instead). The filters are libtest's substring filters,
# whether they sit before or after `--`; the step label is the step's `name:` (a script's own path for a
# step body that lives in scripts/), so a rule that refuses a step can NAME it and not only its job.
#
# Two kinds of file hold a step's commands. The workflow files, and the scripts a step CALLS: a run:
# block that contains an interpolation is parsed by GitHub as one expression with a length cap (quoted
# 21000, comments counted), so a step body big enough to approach it lives under scripts/ and the
# workflow keeps a short run: line -- the integration job's shard-D step is one (scripts/ci-shard-d.sh).
# Such a script says which step it is with a `# ci-run-block: <job id>` line in its header, and this
# reader attributes its invocations to that job, so the rule below -- "the workflow runs exactly the
# binaries the legs say" -- still sees what the step runs. Scripts/named-flakes-check.sh discovers the
# same marker line for the same reason (its self-test covers that side); case 3a here covers this one.
# The same discovery reads scripts/pgsrc-legs.d/, where every leg of integration-pgsrc lives (one
# file per row, each naming that job in its marker): the step bodies of that job left the workflow
# with them, and their invocations are attributed exactly like shard D's.
step_scripts() {
  local f
  for f in scripts/*.sh scripts/pgsrc-legs.d/*.sh; do
    [ -f "$f" ] || continue
    head -n 8 "$f" | grep -qE '^# ci-run-block:[[:space:]]+[A-Za-z0-9_-]+' && printf '%s\n' "$f"
  done
  return 0
}

invocations() { # [FORCED_ID FORCED_FILE] -- one extra file read as ONE step of that job id (rule 6b
  # uses this for scripts/coverage.sh, whose suites run through the script's own ci_run helper; it is
  # not a step body of ci.yml, so it stays out of the default list and out of rules 3, 3a and 5)
  local forced_id=${1:-} forced_file=${2:-}
  awk -v forced_id="$forced_id" -v forced_file="$forced_file" '
    function flush(l,   w, n, i, bins, nb, args, exact, filt, skip, mode, k, tok, lbl) {
      if (l ~ /^[[:space:]]*#/ || l ~ /^[[:space:]]*-?[[:space:]]*name:/ || id == "") return
      # scripts/coverage.sh runs every suite through its own helper, `ci_run <log> <suite>... -- <libtest
      # args>`: the log it tees is the name of that step, and the suites are the tokens after it. Read here so
      # a rule that refuses a run of a binary reaches the nightly coverage workflow too: rule 6b. (The
      # comment sits ABOVE the chain, not between its branches: awk reads a comment there as the end of
      # the if, and `else` after it is a syntax error.)
      if (l ~ /ci-run-binaries\.sh ci-bins\/ci-manifest\.tsv/) { sub(/.*ci-run-binaries\.sh ci-bins\/ci-manifest\.tsv/, "", l); mode = "run" }
      else if (l ~ /cargo test / && l !~ /--no-run/) { sub(/.*cargo test /, "", l); mode = "cargo" }
      else if (l ~ /(^|[[:space:]])ci_run[[:space:]]+/) { sub(/.*ci_run[[:space:]]+/, "", l); mode = "cirun" }
      else return
      # A step body may wrap its whole command in quotes (the copy-set run of the lint job does), so take
      # both quote kinds off before tokenizing: a quote glued to the last token would otherwise be read as
      # part of a filter name. An interpolation is not a name and stays out of the record below.
      gsub(/["\047]/, "", l)
      n = split(l, w, /[[:space:]]+/); nb = 0; args = 0; exact = 0; filt = ""; skip = ""
      for (i = 1; i <= n; i++) {
        tok = w[i]
        if (tok == "") continue
        if (tok ~ /^(2>&1|\||>|;|&&|\|\|)$/) break
        if (!args) {
          if (tok == "--") { args = 1; continue }
          # the first token of a ci_run line is the log it tees: that is the name of that step for a
          # message, not a binary, and the suites are the tokens after it
          if (mode == "cirun" && lbl == "") { lbl = tok; gsub(/["\047$]/, "", lbl); continue }
          if (mode == "run" || mode == "cirun") { if (tok !~ /[$"]/ && (mode == "run" || tok !~ /^-/)) bins[++nb] = tok; continue }
          if (tok == "--test") { bins[++nb] = w[++i]; continue }
          if (tok == "--lib") { bins[++nb] = "lib"; continue }
          if (tok == "--bins") { bins[++nb] = "lazyview"; continue }
          # cargo takes its libtest filters BEFORE `--` as well (`cargo test --lib otel::`, the copy-set
          # guard of the lint job), and a filter is the difference between running a binary and running
          # one module of it: read here, or one filtered run would stand in the rules below for the whole
          # binary. A flag that takes a value eats that value instead -- all of it when the value is a
          # `${{ ... }}` expression, which is a token per word.
          if (tok ~ /^--(features|package|bin|jobs|target|profile|color|format|logfile|manifest-path)$/) {
            if (i < n) { i++; if (w[i] ~ /^\$\{\{/) while (i < n && w[i] !~ /\}\}/) i++ }
            continue }
          if (tok ~ /^-/) continue
          if (tok ~ /[$]/) continue
          filt = filt (filt == "" ? "" : " ") tok; continue }
        if (tok ~ /[$"]/) continue
        if (tok == "--skip") { skip = skip (skip == "" ? "" : " ") w[++i]; continue }
        if (tok == "--color" || tok == "--format" || tok == "--logfile") { i++; continue }
        if (tok == "--exact") { exact = 1; continue }
        if (tok ~ /^-/) continue
        filt = filt (filt == "" ? "" : " ") tok }
      for (k = 1; k <= nb; k++) printf "%s\t%s\t%d\t%s\t%s\t%s\t%s\n", id, bins[k], exact, filt, skip, (lbl != "" ? lbl : stp), mode }
    FNR == 1 { j = 0; id = ""; cont = 0; stp = FILENAME }   # each file starts outside jobs; a script IS one step
    FNR == 1 && forced_file != "" && FILENAME == forced_file { id = forced_id; next }
    /^jobs:/ { j = 1; next }
    j && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { id = $1; sub(/:$/, "", id); stp = ""; next }
    /^[[:space:]]*-?[[:space:]]*name:[[:space:]]/ { stp = $0
      sub(/^[[:space:]]*-?[[:space:]]*name:[[:space:]]*/, "", stp); sub(/^"/, "", stp); sub(/"$/, "", stp); next }
    /^# ci-run-block:[[:space:]]+[A-Za-z0-9_-]+/ { id = $3; next }   # a step body that lives in a script
    { line = (cont ? line " " : "") $0
      if (line ~ /\\$/) { sub(/\\$/, "", line); cont = 1; next }
      cont = 0; flush(line) }
  ' "$CI_YML" "$SOAK_YML" $(step_scripts) ${forced_file:+"$forced_file"}
}

# The teeth of #717's guard, read by rule 6. soak.yml's `soak-proved` is the one job that reddens a
# nightly which ran no 30-minute smoke, so the map pins that it still JUDGES the smoke. The step's WORDS
# are free -- the read may be the SMOKE_RESULT env or an inline `${{ needs.soak-smoke.result }}`, the test
# may be `[` or `[[`, the two operands may swap -- its VERDICT is not: one top-level `if` whose whole
# condition is that one value compared against the literal `success` with `!=`, and a then-branch that ends
# the run. Every other shape is a guard that judges nothing, and a guard that judges nothing is exactly how
# #717 stayed a green nightly with no soak in it. Reads the job block (rule 6's extraction) on stdin and
# prints one word, for rule 6 to put a message on:
#   ok        the guard bites
#   none      no comparison of the smoke's result with `success` is left in the step
#   detached  what it compares is not a value THIS job binds to needs.soak-smoke.result -- a constant
#             reads the same on every night, which is the "made constant" shape
#   positive  it tests FOR success instead of against it: red on a good nightly, green on an empty one
#   crowded   the condition is more than that one comparison, so an added clause can neuter it silently
#   toothless it compares, but the failing branch never exits nonzero (`exit 1` gone, or turned to exit 0)
soak_guard_verdict() {
  awk '
    function trim(s)  { gsub(/^[[:space:]]+|[[:space:]]+$/, "", s); return s }
    # How far a line is indented. The script of a step has its OWN top level: the indentation of its
    # first line after `run: |`. A comparison tucked inside another `if` is not the guard judging anything.
    function indent(s,   p) { p = match(s, /[^ \t]/); return (p ? p - 1 : 100000) }
    # an operand stripped of syntax only: the quotes, the $ and the braces of an expansion
    function strip(s) { gsub(/["\047`]/, "", s); gsub(/[${}[:space:]]/, "", s); return s }
    function cnt(s, t,   n, x) { n = 0; x = index(s, t); while (x) { n++; s = substr(s, x + length(t)); x = index(s, t) } return n }
    function word(s, op) { return (s ~ ("(^|[[:space:]])" op "([[:space:]]|$)")) ? 1 : 0 }
    # a name the step compares is the smoke result only if THIS job binds it to needs.soak-smoke.result
    function bound(n,   k) {
      for (k = 1; k <= NR; k++)
        if (L[k] ~ ("(^|[^A-Za-z0-9_])" n "[[:space:]]*[:=]") && L[k] ~ /needs\.soak-smoke\.result/) return 1
      return 0 }
    # the branch a true condition takes, up to its else/elif/fi, has to end the run
    function bites(i,   k, t) {
      for (k = i; k <= NR; k++) {
        t = trim(L[k])
        if (k == i && sub(/^.*then[[:space:]]*/, "", t) == 0) continue
        if (t ~ /^(else|elif|fi)([^A-Za-z0-9_]|$)/) return 0
        if (t ~ /(^|[;&|([:space:]])exit[[:space:]]+"?[1-9]/) return 1 }
      return 0 }
    # "" for "this line is not a comparison", else the code for the shape that is left
    function verdict(i,   t, c, r, bangs, ops, neq, a, b, lit, P) {
      t = trim(L[i])
      if (t !~ /^(if|elif)[[:space:]]/) return ""
      c = t; sub(/^if[[:space:]]+/, "", c); sub(/^elif[[:space:]]+/, "", c)
      sub(/;[[:space:]]*then[[:space:]]*$/, "", c)
      gsub(/\[\[/, " ", c); gsub(/\]\]/, " ", c); gsub(/\[/, " ", c); gsub(/\]/, " ", c)
      bangs = 0
      while (c ~ /^![[:space:]]*/) { bangs++; sub(/^![[:space:]]*/, "", c) }
      gsub(/[[:space:]]-ne[[:space:]]+/, " != ", c); gsub(/[[:space:]]-eq[[:space:]]+/, " == ", c)
      r = c; gsub(/!=/, " ", r); gsub(/==/, " ", r)
      ops = cnt(c, "!=") + cnt(c, "==") + cnt(r, "=") + cnt(r, "&&") + cnt(r, "||") + cnt(r, "!") \
            + word(r, "-a") + word(r, "-o") + word(r, "-lt") + word(r, "-le") + word(r, "-gt") + word(r, "-ge")
      if (ops == 0) return ""
      if (ops != 1) return "crowded"
      if (cnt(c, "!=") == 1)      { neq = 1; split(c, P, "!=") }
      else if (cnt(c, "==") == 1) { neq = 0; split(c, P, "==") }
      else                        { neq = 0; split(c, P, "=") }
      a = strip(P[1]); b = strip(P[2])
      if (a ~ /needs\.soak-smoke\.result/ || (a ~ /^[A-Za-z_][A-Za-z0-9_]*$/ && bound(a)))      lit = b
      else if (b ~ /needs\.soak-smoke\.result/ || (b ~ /^[A-Za-z_][A-Za-z0-9_]*$/ && bound(b))) lit = a
      else return "detached"
      if (lit !~ /(^|[^A-Za-z0-9_])success([^A-Za-z0-9_]|$)/) return "none"
      if ((neq && bangs % 2 == 0) || (!neq && bangs % 2 == 1)) return (bites(i) ? "ok" : "toothless")
      return "positive" }
    { L[NR] = $0 }
    END {
      # each `run: |` block has its own top level: the indentation of its first line
      base = -1; inrun = 0
      for (i = 1; i <= NR; i++) {
        t = L[i]
        if (t ~ /^[[:space:]]*run:[[:space:]]*[|>]/) { inrun = 1; base = -1; continue }
        if (!inrun || t ~ /^[[:space:]]*$/) continue
        n = indent(t)
        if (base < 0) base = n
        if (n < base) { inrun = 0; continue }
        TOP[i] = (n == base) }
      code = "none"
      for (i = 1; i <= NR; i++) {
        if (!TOP[i]) continue
        v = verdict(i)
        if (v == "ok") { print "ok"; exit }
        if (v != "" && code == "none") code = v }
      print code
    }'
}

# ---- the self-test ------------------------------------------------------------------------------------
self_test_manifest() {
  local rc=0 manifest=${1:-} tests units_jobs out bg binv b exe prefix groups
  local -A logical_seen=() physical_seen=() physical_unprefixed=()
  err() { echo "::error title=ci-cells self-test::$*" >&2; rc=1; }
  [ -n "$manifest" ] && [ -f "$manifest" ] || { err "no manifest at $manifest"; return 1; }
  while IFS=$'\t' read -r b exe prefix groups; do
    [ -n "$b" ] || continue
    if [ -z "$exe" ] || [ ! -x "$exe" ]; then err "suite $b has no executable at $exe ($manifest)"; fi
    case ${prefix:-} in
      ""|"-") prefix= ;;
      *::) ;;
      *) err "suite $b has invalid module prefix '$prefix' (expected a trailing ::)"; prefix= ;;
    esac
    if [ -n "${logical_seen[$b]+yes}" ]; then err "suite $b occurs more than once in $manifest"; fi
    logical_seen[$b]=1
    if [ -n "$exe" ]; then
      if [ -n "${physical_seen[$exe]+yes}" ] && { [ -z "$prefix" ] || [ -n "${physical_unprefixed[$exe]+yes}" ]; }; then
        err "physical executable $exe is shared by logical suites without a module prefix on every row"
      fi
      [ -n "$prefix" ] || physical_unprefixed[$exe]=1
      physical_seen[$exe]=1
    fi
  done < "$manifest"
  tests=$(while IFS=$'\t' read -r b exe prefix _; do
      [ -n "$b" ] || continue
      [ -x "$exe" ] || continue
      prefix=${prefix:-}; [ "$prefix" = "-" ] && prefix=
      "$exe" --list 2>/dev/null | awk -v p="$prefix" -v b="$b" '
        /: test$/ { t = $0; sub(/: test$/, "", t)
          if (p != "") { if (index(t, p) != 1) next; t = substr(t, length(p) + 1) }
          if (t != "") print b "\t" t }'
    done < "$manifest")
  units_jobs=$(for x in $UNITS cells; do printf '%s\t%s\n' "$x" "$(unit_job_ids "$x")"; done)
  out=$(awk -F'\t' -v cs=" $(cell_suites) " -v sk="$(skips)" -v manifest_bins=" $(cut -f1 "$manifest" | tr '\n' ' ') " '
    FILENAME == ARGV[1] { n = split($0, w, " "); b = w[1]; f = w[2]; u = ""
                          for (i = 3; i <= n; i++) { if (w[i] == "none" || w[i] == "child") { u = (u == "" ? "none" : u); break } u = u (u == "" ? "" : " ") w[i] }
                          if (f == "*") star[b] = u; else { nl[b]++; lf[b, nl[b]] = f; lu[b, nl[b]] = u }; next }
    FILENAME == ARGV[2] { uj[$1] = " " $2 " "; next }
    FILENAME == ARGV[3] { ni++; ij[ni] = $1; ib[ni] = $2; ie[ni] = $3; ifl[ni] = $4; isk[ni] = $5; next }
    { b = $1; t = $2; seen[b] = 1
      best = 0; bl = -1
      for (i = 1; i <= nl[b]; i++) if (index(t, lf[b, i]) && length(lf[b, i]) > bl) { best = i; bl = length(lf[b, i]) }
      if (best) { u = lu[b, best]; hit[b, best] = 1 } else if (b in star) u = star[b]; else u = "cells"
      if (u == "none") next
      if (u == "" || u == "-") { orphan[b] = orphan[b] " " t; norph[b]++; next }
      ran = 0; m = split(u, U, " ")
      for (k = 1; k <= m && !ran; k++) {
        if (U[k] == "cells") {
          if (index(cs, " " b " ")) { ok = 1; ns = split(sk, S, " "); for (q = 1; q <= ns; q++) if (S[q] != "--skip" && index(t, S[q])) ok = 0; if (ok) ran = 1 }
          continue
        }
        for (x = 1; x <= ni && !ran; x++) {
          if (ib[x] != b || !index(uj[U[k]], " " ij[x] " ")) continue
          ok = 1; ns = split(isk[x], S, " "); for (q = 1; q <= ns; q++) if (index(t, S[q])) ok = 0
          if (ok && ifl[x] != "") { ok = 0; nf = split(ifl[x], F, " "); for (q = 1; q <= nf; q++) if (ie[x] ? t == F[q] : index(t, F[q])) ok = 1 }
          if (ok) ran = 1 } }
      if (!ran) { miss[b] = miss[b] " " t; nmiss[b]++; mu[b] = u } }
    END {
      for (b in norph) printf "%s: %d test(s) belong to no leg, so no job runs them:%s\n", b, norph[b], substr(orphan[b], 1, 300)
      for (b in nmiss) printf "%s: %d test(s) belong to [%s], but no job of those units selects them (the cells skip them, or the job filters run others):%s\n", b, nmiss[b], mu[b], substr(miss[b], 1, 300)
      for (key in lf) { split(key, kk, SUBSEP); b = kk[1]
        if (!index(manifest_bins, " " b " ")) printf "the leg %s %s names a binary the build does not have\n", b, lf[key]
        else if (!((b, kk[2]) in hit)) printf "the leg %s %s matches no test of %s (renamed or deleted: fix the leg)\n", b, lf[key], b } }
  ' <(legs) <(printf '%s\n' "$units_jobs") <(invocations) <(printf '%s\n' "$tests"))
  while read -r line; do [ -n "$line" ] && err "$line"; done <<<"$out"
  bg=$(bin_groups)
  for binv in $(cut -f2 <<<"$bg" | tr ' ' '\n' | grep . | sort -u); do
    cut -f1 "$manifest" | grep -qxF "$binv" || err "an archive names suite $binv, which the build does not have ($manifest)"
  done
  return $rc
}

self_test() {
  local rc=0 p r b t u j s manifest=${1:-}
  err() { echo "::error title=ci-cells self-test::$*" >&2; rc=1; }
  # 1. every unit the map names exists; every tracked src/ and tests/ path has its own rule
  while read -r _ u; do for x in $u; do case " $UNITS " in *" $x "*) ;; *) err "the map names unknown unit '$x'";; esac; done; done < <(rules)
  while read -r p; do
    [ -n "$(rule_of "$p")" ] || err "$p matches no rule of the map (it would select the full set): give it a line in scripts/ci-cells.sh"
  done < <(git ls-files src tests)
  local map map_sources map_duplicates
  map=$(logical_map_file)
  [ -f "$map" ] || err "logical suite map $map is missing"
  if [ -f "$map" ]; then
    map_sources=$(awk -F'\t' '$1 != "" && $1 !~ /^#/ { if (NF >= 4 && $4 != "") print $4; else print "tests/" $1 ".rs" }' "$map" | sort)
    map_duplicates=$(awk -F'\t' '$1 != "" && $1 !~ /^#/ { print $1 }' "$map" | sort | uniq -d)
    [ -z "$map_duplicates" ] || err "the logical suite map $map names '$(tr '\n' ' ' <<<"$map_duplicates")' more than once"
    while read -r map_source; do
      [ -n "$map_source" ] || continue
      [ -f "$map_source" ] || err "the logical suite map $map names missing source $map_source"
    done <<<"$map_sources"
    for map_source in tests/*.rs; do
      grep -qxF "$map_source" <<<"$map_sources" \
        || err "tracked suite $map_source has no row in the logical suite map $map"
    done
  fi
  # 2. the legs: known units, known binaries; every leg of a suite is selected by the suite's own path
  local all; all=" $(suites | tr '\n' ' ') lib lazyview "
  while read -r b t u; do
    read -ra uu <<<"$u"
    case " $all " in *" $b "*) ;; *) err "a leg names binary '$b', which is no suite (tests/$b.rs) and not lib/lazyview";; esac
    case ${uu[0]} in none|-|child) continue;; esac
    for x in "${uu[@]}"; do case " cells $UNITS " in *" $x "*) ;; *) err "the leg '$b $t' names unknown unit '$x'";; esac; done
  done < <(legs)
  for s in $(suites); do
    local own source; source=$(suite_source "$s"); own=$(rule_of "$source"); own=" $(normalize ${own#* }) "
    own=${own/ lts / cells }; own=${own/ groups / cells }; own=${own/ supoff / cells }; own=${own/ chaos2 / chaos }
    while read -r lu; do
      [ -n "$lu" ] || continue
      local hit=false
      case $own in *" full "*) hit=true;; esac
      for x in $lu; do case $own in *" $x "*) hit=true;; esac; [ "$x" = pg ] && case $own in *" pgall "*) hit=true;; esac; done
      [ "$hit" = true ] || err "$source runs in [$lu] (its legs) but its own rule selects [$own]: a change to the suite would not run it there"
    done < <( { legs | awk -v b="$s" '$1 == b && $2 != "*" && $3 != "none" && $3 != "child" && $3 != "own" { $1 = ""; $2 = ""; sub(/^  /, ""); print }'; star_units "$s"; } )
  done
  # 3. the two workflow files run exactly the binaries the legs say, in the jobs of their units
  local inv; inv=$(invocations | awk -F'\t' '{ print $1, $2 }' | sort -u)
  while read -r j b; do
    local ok=false
    while read -r u; do for x in $u; do case " $(unit_job_ids "$x") " in *" $j "*) ok=true;; esac; done
    done < <(legs | awk -v b="$b" '$1 == b && $2 != "*" { $1 = ""; $2 = ""; print }'; star_units "$b")
    [ "$ok" = true ] || err "the workflow job '$j' runs binary '$b', but no leg of '$b' names a unit of that job: add it to LEGS (and the suite's path rule)"
  done <<<"$inv"
  legs | awk '$1 == "failover_source" && $2 == "failover_purged_past_stops" && $3 == "own" { ok=1 } END { exit ok ? 0 : 1 }' \
    || err "failover_purged_past_stops must be the integration own leg; none hides the shard-D purge run from the manifest audit"
  # 3a. a step whose commands live in a SCRIPT is still read as that step. A run: block that contains
  #     an interpolation is one GitHub expression with a length cap, so the big step bodies moved out
  #     to scripts/ and the workflow kept a short run: line -- scripts/ci-shard-d.sh is the integration
  #     job's shard-D body. The pin below is the case the map would lose SILENTLY: `ddl` has no leg, so
  #     case 3 above cannot notice that shard D's per-flavor ddl run vanished. What keeps it visible is
  #     the script's marker line, so this fails on a dropped marker, one pushed past the header (the
  #     reader looks at the first 8 lines), or a renamed script.
  grep -qx 'scripts/ci-shard-d.sh' <<<"$(step_scripts)" \
    || err "scripts/ci-shard-d.sh is not read as a CI step body: its header carries no '# ci-run-block: <job id>' line in its first 8 lines, and invocations() attributes a step body outside the workflow files only through that line"
  grep -qx 'integration ddl' <<<"$inv" \
    || err "the integration job no longer names the ddl binary, so shard D's per-flavor ddl run is not being read: it lives in the step's script (scripts/ci-shard-d.sh) since the length-cap move -- check that file's marker line, its path, and its ci-run-binaries.sh invocation"
  #     The PostgreSQL-source job is the same read one level deeper: EVERY one of its legs is a file
  #     of scripts/pgsrc-legs.d/ (one per row of the matrix), so the silent-loss case exists twice
  #     -- the directory stopping to be read as step bodies (its invocations vanish: the job would
  #     run nothing) and stopping to feed legs() (the map rows vanish: the cells and --explain stop
  #     routing them). Both are pinned here, and per file on the marker's job id, because a row is
  #     worth nothing unless the job that owns it runs it.
  local lg fbin
  for lg in scripts/pgsrc-legs.d/*.sh; do
    [ -f "$lg" ] || continue
    grep -qx "$lg" <<<"$(step_scripts)" \
      || err "$lg is not read as a CI step body: its header carries no '# ci-run-block: integration-pgsrc <name>' line in its first 8 lines, so invocations() cannot attribute its PGSRC_CMD and the pgsrc job would run no PostgreSQL-source test at all"
    fbin=$(awk -F'"' '/^PGSRC_CMD="/ { split($2, w, /[ ]+/); print w[3]; exit }' "$lg")
    grep -qx "integration-pgsrc $fbin" <<<"$inv" \
      || err "$lg: its PGSRC_CMD runs '$fbin', but invocations() attributes no such binary to integration-pgsrc -- the marker line, the PGSRC_CMD's literal 'scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv ' prefix, or the file's path is wrong"
  done
  # One file is one step for the reader: it flushes a step's scope when a new script begins, so two
  # files sharing a step NAME would be read as one step and their gates judged together.
  local lgn lgu
  lgn=$(sed -n 's/^# ci-run-block:[ ]*integration-pgsrc[ ]\{1,\}"\{0,1\}\(.*\)"\{0,1\}[ ]*$/\1/p' \
          scripts/pgsrc-legs.d/*.sh | sort -u | wc -l)
  lgu=$(ls scripts/pgsrc-legs.d/*.sh 2>/dev/null | wc -l)
  [ "$lgn" = "$lgu" ] \
    || err "scripts/pgsrc-legs.d/ holds $lgu leg files but only $lgn distinct step names on their '# ci-run-block:' lines: the reader flushes one step per script, so two files naming one step have their commands and gates judged as a single step (give each row its own name after the job id)"
  pgsrc_legs_table | grep -qxF 'pgsrc_ha pgsrc_ha_readiness_prints_the_real_statement pgsrc' \
    || err "the map no longer holds the pgsrc_ha leg row: scripts/pgsrc-legs.d/'s rows reach legs() only through pgsrc_legs_table() -- check that function and the file that carries this row"
  #     And the SET of legs is pinned, one name at a time. This is the case every reader of the
  #     directory passes quietly: pgsrc_legs_table() above, the runner's legs, and scripts/named-flakes-check.sh's
  #     by-name gates all read scripts/pgsrc-legs.d/, so a leg file that is deleted, or renamed to
  #     something the *.sh glob does not match, makes the three of them agree the leg never existed --
  #     one fewer leg runs, the map loses its row, the by-name gate is gone, and lint stays GREEN. The
  #     leg count in this self-test's ok line is a number nobody reads (measured 2026-12-12: a leg file
  #     moved out of the directory printed 65 -> 63 and exited 0). So the contract is a LIST, and it
  #     lives ONCE: the PGSRC_LEGS_PINNED array of scripts/ci-pgsrc-legs.sh, one name per line, which
  #     pgsrc_pinned_names() reads here. This self-test used to carry its own copy (four names to a
  #     wrapped line, two files, every PostgreSQL PR reflowing both); the copy is gone and the pin is
  #     not, because what makes it a pin is these two loops over the DIRECTORY, not where the names are
  #     written down. ADDING A LEG MEANS ITS FILE IN scripts/pgsrc-legs.d/ *AND* ITS LINE IN THAT ARRAY,
  #     and the cases after this one fail when the directory and the list drift apart in either
  #     direction, in the map and in the runner. Nothing here is a formality: the rule the step bodies
  #     this job moved out of .github/workflows/ci.yml used to state in their own comments was "a leg
  #     that stops running turns that step red instead of vanishing quietly", and the two false greens
  #     of 2026-12-12 (`0 passed; 37 filtered out`, --exact on a bare lib-test name exiting 0) are the
  #     same class of hole -- a gate that reads what is there instead of what must be there.
  local leg_pin
  leg_pin=$(pgsrc_pinned_names)
  [ -n "$leg_pin" ] \
    || err "scripts/ci-pgsrc-legs.sh carries no PGSRC_LEGS_PINNED=( ... ) list this self-test can read (one bare name per line between the parentheses): a contract that reads as nothing names no leg, and every leg of the directory would then be an unreviewed one"
  local leg_declared leg_have leg_want leg_dupes leg_name leg_chk leg_chk_rc=0 leg_rmiss
  # the names as the directory declares them: the same lines the readers parse, with any quoting the
  # author used taken off (the runner sources the file and would still see the value, so a quoted
  # PGSRC_LEG must not read here as a leg that does not exist)
  leg_declared=$(sed -n 's/^PGSRC_LEG=//p' scripts/pgsrc-legs.d/*.sh 2>/dev/null \
                  | tr -d "\"'" | tr -s ' \t' '\n' | sed '/^$/d')
  leg_have=$(printf '%s\n' "$leg_declared" | sort -u)
  # shellcheck disable=SC2086 # word-splitting the list IS the read
  leg_want=$(printf '%s\n' $leg_pin | sed '/^$/d' | sort)
  leg_dupes=$(printf '%s\n' "$leg_want" | uniq -d)      # already sorted, so uniq -d needs no sort
  [ -z "$leg_dupes" ] \
    || err "PGSRC_LEGS_PINNED in scripts/ci-pgsrc-legs.sh, which this self-test reads, names '$(tr '\n' ' ' <<<"$leg_dupes")' twice: the list is the contract, and a name in it twice (the usual shape is a merge that kept both sides) makes the pin accept a directory that has lost the other leg (scripts/ci-pgsrc-legs.sh --check refuses this too)"
  while read -r leg_name; do
    [ -n "$leg_name" ] || continue
    grep -qx -- "$leg_name" <<<"$leg_have" \
      || err "no leg file of scripts/pgsrc-legs.d/ declares PGSRC_LEG=$leg_name: this self-test pins that leg as one integration-pgsrc runs, and the directory does not hold it. Every reader of that directory reads what is there -- pgsrc_legs_table(), scripts/ci-pgsrc-legs.sh, scripts/named-flakes-check.sh -- so a deleted or renamed leg file drops the leg, its map row and its by-name gate and leaves lint green: that is exactly what this pin exists to stop. Put the file back, or take the name out of PGSRC_LEGS_PINNED in scripts/ci-pgsrc-legs.sh -- the ONE list, which this self-test reads through pgsrc_pinned_names() -- when the leg was really retired."
  done <<<"$leg_want"
  while read -r leg_name; do
    [ -n "$leg_name" ] || continue
    grep -qx -- "$leg_name" <<<"$leg_want" \
      || err "scripts/pgsrc-legs.d/ holds a leg file declaring PGSRC_LEG=$leg_name that the pinned set of this self-test does not name: a leg nobody reviewed, whose map row and by-name gate nothing was ever asked to cover. Add the name to PGSRC_LEGS_PINNED in scripts/ci-pgsrc-legs.sh in the same commit as the file (this self-test reads that one list, so there is nothing else to edit)."
  done <<<"$leg_have"
  leg_dupes=$(printf '%s\n' "$leg_declared" | sort | uniq -d)
  [ -z "$leg_dupes" ] \
    || err "two leg files of scripts/pgsrc-legs.d/ declare the same PGSRC_LEG=$(tr '\n' ' ' <<<"$leg_dupes"): their logs would overwrite each other and the job's skip guard would judge one run twice (scripts/ci-pgsrc-legs.sh --check refuses this too)"
  #     The leg directory and its spliced rules (lv-super's routing pass of 2026-12-13). The
  #     directory must select the pgsrc job on its own -- a PR that edits only a leg file ran no
  #     pgsrc job and never once ran its leg -- and every path a leg file declares is in the map
  #     BECAUSE pgsrc_rules_table() splices it: the MAP table no longer carries the eleven
  #     tests/pgsrc_*.rs rows, so deleting a leg file drops its path's routing and these two
  #     cases are what catch it.
  rules | awk '$1=="scripts/pgsrc-legs.d/*"{f=1; if ($2=="base" && $3=="lts" && $4=="pgsrc") ok=1}
               END{exit ok?0:1}' \
    || err "scripts/pgsrc-legs.d/* no longer selects base lts pgsrc: a PR that edits only a leg file would never run its leg -- the rule sits beside the scripts/* catch-all"
  local pp pu prow
  while IFS=' ' read -r pp pu <&3; do
    [ -n "$pp" ] || continue
    prow=$(grep -xF "$pp $pu" <<<"$(rules)")
    [ -n "$prow" ] \
      || err "the leg file that declares PGSRC_PATHS $pp no longer routes it to '$pu': pgsrc_rules_table() stopped splicing it, or the leg file is gone -- the MAP table no longer holds these rows, so this pin is their only proof"
  done 3< <(pgsrc_rules_table)
  #     The same set, as the RUNNER sees it. scripts/ci-pgsrc-legs.sh carries PGSRC_LEGS_PINNED -- the
  #     one list, the one this self-test just read -- for its own --check and run mode, so (a) the
  #     contract is not a file the gate alone consults: the CI step itself refuses a shortened directory
  #     before a leg runs, and (b) the runner may not see a different directory than the map does:
  #     --check runs against
  #     the tree here, in the way ci.yml calls the script, with the --self-test fixture override removed
  #     from the environment (that variable exists so the runner's own fixtures can name their four legs).
  leg_chk=$(env -u PGSRC_LEGS_EXPECTED scripts/ci-pgsrc-legs.sh --check 2>&1) || leg_chk_rc=$?
  [ "$leg_chk_rc" = 0 ] \
    || err "scripts/ci-pgsrc-legs.sh --check is red on this tree (rc $leg_chk_rc): $(grep -m1 '::error::' <<<"$leg_chk" || echo 'no ::error:: in its output')"
  # only when --check agreed: its own ::error:: (quoted above) is the message about what it saw, and a
  # second error listing every leg it never printed says nothing new
  if [ "$leg_chk_rc" = 0 ]; then
    leg_rmiss=$(comm -23 <(printf '%s\n' "$leg_want") \
                        <(sed -n 's/^ok: \([^ ]*\) .*/\1/p' <<<"$leg_chk" | sort))
    [ -z "$leg_rmiss" ] \
      || err "scripts/ci-pgsrc-legs.sh --check did not report the leg(s) '$(tr '\n' ' ' <<<"$leg_rmiss")' that this self-test pins: the runner and the map read the same directory, so the runner stopped reading it -- check its PGSRC_LEGS_PINNED, the file's PGSRC_LEG= line, and its '# ci-run-block: integration-pgsrc <name>' marker"
  fi
  #     Exec bit, checked here because NOTHING else can: ci.yml runs the runner as a command
  #     (`run: scripts/ci-pgsrc-legs.sh`), while every local check and this self-test runs it through
  #     bash, where a lost mode bit is invisible until the job dies 126 in scope (#723, 2026-12-12).
  [ -x scripts/ci-pgsrc-legs.sh ] \
    || err "scripts/ci-pgsrc-legs.sh is not executable in the tree: .github/workflows/ci.yml's integration-pgsrc step calls it as a command, so a 100644 mode is an exit 126 in the job. git ls-tree -r HEAD -- scripts/ci-pgsrc-legs.sh must read 100755 (fix the mode with 'chmod +x' and commit it, do not amend around it)."

  while read -r b t u; do
    for x in $u; do
      case $x in none|-|child) break;; esac
      case $x in cells) case " $(cell_suites) " in *" $b "*) ;; *) err "the leg '$b $t' says the cells run it, but no shard runs '$b'";; esac; continue;; esac
      local found=false
      for j in $(unit_job_ids "$x"); do grep -qx "$j $b" <<<"$inv" && found=true; done
      [ "$found" = true ] || err "the leg '$b $t' names unit '$x', but none of its jobs ($(unit_job_ids "$x")) runs '$b' in ci.yml or soak.yml"
    done
  done < <(legs)
  # 3b. a repo file a test reads (a "/<dir>/..." path literal under tests/) routes to the cells, so a
  #     change to it runs that test
  while read -r p; do
    r=$(rule_of "$p")
    case " ${r#* } " in *" lts "*|*" groups "*|*" full "*) ;; *) err "a test reads $p, but its rule (${r:-none: full}) selects no integration cell";; esac
  done < <(grep -rhoE '"/(deploy|docker|scripts|examples|docs|src|\.github)/[^" ]+"' tests | tr -d '"' | sed 's|^/||' | sort -u)
  # 4. the names --required prints are the workflows': every job id named here exists (the nightly's
  #    three in soak.yml, #327), the matrix templates match
  for j in scope lint helm unit deny nodefault build-tests ci-ok golden-plans integration-multi integration-pg integration-pg-multi integration-pgsrc e2e scan-image failover-async galera114 pxc84 gr84 soak-pr soak-smoke gr84-mp galera114-rsu; do
    [ -n "$(job_name "$j")" ] || err "$(yml_of_job "$j") has no job '$j' with a name: (--required would print an empty name)"
  done
  local want
  for want in "integration:integration (\${{ matrix.group }} group, shard \${{ matrix.shard }}\${{ matrix.supervisor && format(', supervisor {0}', matrix.supervisor) || '' }}\${{ matrix.advisory && ', advisory' || '' }})" \
              "features:optional features (\${{ matrix.features }})" \
              "soak-pr:soak smoke (\${{ matrix.flavor }}, bounded 5 min)" "soak-smoke:soak smoke (\${{ matrix.flavor }})"; do
    [ "$(job_name "${want%%:*}")" = "${want#*:}" ] || err "$(yml_of_job "${want%%:*}")'s ${want%%:*} name is '$(job_name "${want%%:*}")', --jobs renders '${want#*:}'"
  done
  for j in soak-pr soak-smoke; do
    local fl; fl=$(awk -v id="$j" '$0 ~ "^  " id ":" { f = 1; next } f && /^  [^ #]/ { exit } f && /- flavor:/ { printf "%s ", $3 }' "$(yml_of_job "$j")")
    [ "$fl" = "$SOAK_FLAVORS " ] || err "$(yml_of_job "$j")'s $j matrix flavors are '$fl', SOAK_FLAVORS is '$SOAK_FLAVORS'"
  done
  # 4a. The Makefile fallback is rendered from this same matrix, not a second hand-kept list.
  # `make -n` does not run cargo or any server; it only expands COMPOSE_DSNS for this comparison.
  local fallback_dsns fallback_rc=0
  fallback_dsns=$(make -n test-integration | sed -n "s/.*dsns='\([^']*\)'.*/\1/p") || fallback_rc=$?
  [ "$fallback_rc" = 0 ] || err "make -n test-integration failed (rc $fallback_rc), so the fallback drift check could not run"
  [ "$fallback_dsns" = "$(blocking_dsns)" ] \
    || err "Makefile's COMPOSE_DSNS fallback differs from scripts/ci-cells.sh --blocking-dsns; derive it from MYSQL + MARIA instead of keeping a literal"
  [ -n "$(features_of)" ] || err "no features: [..] matrix in ci.yml's features job"
  # 5. with the build: every test of every binary belongs to a leg, and a job of that leg really runs
  #    it (the cells: unless a cell --skip matches it; any other job: its invocation's own filters);
  #    no leg's filter is stale
  if [ -n "$manifest" ]; then
    self_test_manifest "$manifest"
  fi
  # 6. no run of ci.yml runs a long soak. soak_smoke_30m (30 min) and soak_long (the local release
  #    gate, scripts/soak.sh long, #424) are not the cells' and not a pull request's: shard d's catch-all
  #    DOES run the soak binary (its `*` leg is `cells`), so the two must stay in the cells' --skip list;
  #    no leg may hand them to the cells; no unit set a run can select may name the 30-minute job; the
  #    scope job may not turn it on for ANY event of ci.yml (#327 moved the job to soak.yml, so a
  #    `soak30=true` here would select nothing at all); and soak.yml's own `if` may not name
  #    pull_request. #449's first
  #    ready run 46774329279 had all of this open: a CI-only diff selected `full`, `full` read as
  #    "soak30 too", and the soak's own 3600s cap (`soak smoke (mariadb1011)`) turned the PR red.
  case " $(cell_suites) " in
    *" soak "*)
      local sk; sk=" $(skips) "
      for t in soak_smoke_30m soak_long; do
        case $sk in *" --skip $t "*) ;; *) err "shard d's catch-all runs the soak binary but --skips has no --skip $t: a group cell would run it (its real jobs are soak-pr, soak-smoke, and scripts/soak.sh long)";; esac
      done;;
  esac
  for t in soak_smoke_30m soak_long; do
    legs | awk -v b=soak -v f="$t" '$1 == b && $2 == f { for (i = 3; i <= NF; i++) { if ($i == "none") break; if ($i == "cells") exit 3 } }' \
      || err "the leg 'soak $t' hands the test to the cells: a group cell would run it (rule 6)"
  done
  local us
  while read -r us; do
    [ -n "$us" ] || continue
    local long; long=$(jobs_of $us | grep -E '^soak smoke \(' | grep -v 'bounded 5 min' | paste -sd, - || true)
    [ -z "$long" ] || err "the unit set [$us], which a run can select, gives that run the 30-minute soak ($long): soak-smoke is soak.yml's nightly job, never a ci.yml check"
  done < <( { rules | awk '{ $1 = ""; sub(/^ /, ""); print }'; echo full; echo soak30; } | sort -u)
  local sc ev files draft lab
  for ev in pull_request push workflow_dispatch; do
    for draft in false true; do
      for lab in '[]' '["ci:full"]' '["ci:selected"]'; do
        for files in $'tests/soak.rs\ntests/common/soakcheck.rs\n.github/workflows/ci.yml\nsrc/engine.rs' ''; do
          sc=$(EVENT=$ev DRAFT=$draft LABELS=$lab scope <<<"$files" 2>/dev/null) \
            || die "--scope failed inside the self-test"
          grep -qx 'soak30=false' <<<"$sc" \
            || err "scope gave the 30-minute soak to a $ev run (draft=$draft labels=$lab files='$(tr '\n' ' ' <<<"$files")'): $(grep -E '^soak30=' <<<"$sc" || true) — soak-smoke is soak.yml's job, no run of ci.yml has it (#327)"
        done
      done
    done
  done
  for j in $NIGHTLY_JOBS; do
    if grep -q "^  $j:[[:space:]]*$" "$CI_YML"; then
      err "ci.yml has a '$j' job again: the nightly's jobs are soak.yml's (#327), so the map would read them from the wrong file"
    fi
  done
  local sm_if; sm_if=$(awk '
    !done && /^  soak-smoke:[[:space:]]*$/ { f = 1; next }
    f && /^  [^ #]/ { done = 1; next }
    f && !done && /^    if:/ { sub(/^    if:[[:space:]]*/, ""); print; done = 1 }' "$SOAK_YML")
  [ -n "$sm_if" ] || err "soak.yml's soak-smoke job has no if: the self-test cannot read what runs the nightly's mandatory leg"
  # #717: this used to demand the WORDS of a positive event list (`schedule` then `workflow_call`, no
  # `pull_request` anywhere in the line). That is a wording snapshot, and a wording snapshot is what let the
  # schedule run no soak at all: an `if` that asks github.event_name to be one of a list does not fail when
  # the name stops matching, it skips the job, and a skipped job is green. Read the INVARIANT instead — the
  # mandatory leg must keep its status check, must be able to be false, and must not be able to run on a
  # pull request. The last one is enforced below, where it actually lives: this file's own `on:` arms.
  case $sm_if in *'!cancelled()'*) ;; *) err "soak.yml's soak-smoke if lost the !cancelled() status check ($sm_if): without it a cancelled run and a run that skipped the mandatory smoke read the same";; esac
  local sm_rest="${sm_if#*'!cancelled()'}"
  sm_rest="${sm_rest//'\${{'/}"; sm_rest="${sm_rest//'}}'/}"
  sm_rest=$(tr -d '[:space:]' <<<"$sm_rest"); sm_rest=${sm_rest//&&/}
  if [ -z "$sm_rest" ] || [ "$sm_rest" = true ]; then
    err "soak.yml's soak-smoke if is trivially true ($sm_if): a mandatory leg whose if cannot come out false lets a genuine skip pass as green (#717: a nightly that runs nothing is worse than a red one)"
  fi
  case $sm_if in *"== 'pull_request'"*|*'== "pull_request"'*) err "soak.yml's soak-smoke if selects pull_request ($sm_if): the 30-minute smoke is the nightly's, no pull request runs it (#449's ready run 46774329279)";; esac
  # an "everything except" gate is honest only if the event it excludes IS the pull request
  if grep -q "event_name != " <<<"$sm_if" && ! grep -qE "event_name != 'pull_request'|event_name != \"pull_request\"" <<<"$sm_if"; then
    err "soak.yml's soak-smoke if excludes an event other than the pull request ($sm_if): an 'everything except' gate that still includes pull_request would put a 30-minute soak on a pull request"
  fi
  # Where rule 6's purpose really lives, and what its substring ban only imitated: no pull request can
  # reach this file at all. Both halves are structural, so neither depends on how a job's `if` is worded.
  if awk '/^on:/ { f = 1; next } f && /^[^ #]/ { exit } f' "$SOAK_YML" | grep -qE '^[[:space:]]+pull_request\b'; then
    err "$SOAK_YML grew a pull_request arm: the 30-minute smoke would become reachable from a pull request, which no run of ci.yml may pay for and no PR may skip-green (#327, #717)"
  fi
  if grep -qE 'uses:[[:space:]]*\./\.github/workflows/soak\.yml' "$CI_YML"; then
    err "$CI_YML calls $SOAK_YML: every event of ci.yml, pull_request included, would then reach the nightly's 30-minute smoke — the job belongs to soak.yml, which only nightly.yml calls (#327, #717)"
  fi
  #    And the teeth, which everything above only surrounds. What keeps a nightly that ran NO 30-minute
  #    smoke from reading green is one job: soak.yml's `soak-proved`. #717's review found that the map pinned
  #    everything AROUND it — the matrix names, the `on:` arms, the smoke's own `if` — but never that the
  #    guard still JUDGES anything, so the defect class #717 is about could return through a second door:
  #    somebody tidies the step, the guard stops comparing, `--self-test` still prints ok. Each of these was
  #    silent before: the `needs:` edge to the smoke deleted (its needs.soak-smoke.result is then nobody's
  #    result), the comparison removed, turned round, made to compare a constant, or neutered by a second
  #    clause, the failing branch without its `exit`, `continue-on-error` added to the one job whose whole job
  #    is to redden the run, the job's `!cancelled()` dropped, and the job replaced in ci.yml by a same-named
  #    stub (which `--names` cannot see, since `job_name` reads both files — that half is `NIGHTLY_JOBS` above
  #    plus the loop that reads it). Probe runs 48966163521
  #    (success, both smokes and the guard green) and 48970001712 (failure, smokes skipped, guard red) prove
  #    the BEHAVIOUR is right today; these pins keep the map able to say so, so nobody has to read the step
  #    to find out whether it bites. The step's words stay free (see soak_guard_verdict); its verdict is not.
  local gp gp_needs gp_if gp_coe gv
  gp=$(awk '!s && /^  soak-proved:[[:space:]]*$/ { s = 1; next } s && /^  [^ #]/ { exit } s' "$SOAK_YML")
  if [ -z "$gp" ]; then
    err "soak.yml has no soak-proved job at all: the guard that reddens a nightly which ran no 30-minute smoke is gone, so a skipped smoke would read green (#717; rule 9 reports the missing check name too)"
  else
    gp_needs=$(awk '
      !k && /^    needs:/ { k = 1; sub(/^    needs:[[:space:]]*/, ""); if ($0 ~ /[^[:space:]]/) { print; exit } next }
      k && /^      [-A-Za-z0-9_]/ { sub(/^[[:space:]-]+/, ""); print; next }
      k { exit }' <<<"$gp")
    case $gp_needs in *soak-smoke*) ;; *)
      err "soak.yml's soak-proved guard does not need soak-smoke (its needs: is '${gp_needs:-nothing}'): with no edge to the smoke, needs.soak-smoke.result is nobody's result, so the guard judges nothing and a nightly that ran no smoke reads green (#717)";; esac
    gp_if=$(awk '/^    if:/{ sub(/^    if:[[:space:]]*/, ""); print; exit }' <<<"$gp")
    case $gp_if in *'!cancelled()'*) ;; *)
      err "soak.yml's soak-proved guard lost its !cancelled() (its if reads '${gp_if:-nothing}'): a nightly whose smoke was SKIPPED would skip the guard with it, and a skipped guard is green — that is exactly how #717 stayed a nightly with no soak in it";; esac
    gp_coe=$(awk '/^[[:space:]]*continue-on-error:/ { v = $0; sub(/^[^:]*:[[:space:]]*/, "", v); sub(/[[:space:]]+$/, "", v); if (v != "false") printf "%s ", v }' <<<"$gp")
    [ -z "$gp_coe" ] || err "soak.yml's soak-proved guard has continue-on-error ($gp_coe): a guard you can tell to keep going is not a guard — the mandate to have run the smoke has to be able to redden the nightly (#717)"
    gv=$(soak_guard_verdict <<<"$gp")
    case $gv in
      ok) ;;
      none)      err "soak.yml's soak-proved guard no longer compares anything with success: a guard that judges nothing lets a nightly that ran no 30-minute smoke read green. Its step must test the value it reads from needs.soak-smoke.result against success and end the run when it differs (#717)";;
      positive)  err "soak.yml's soak-proved guard tests FOR success instead of against it: the nightly would go red on a good smoke and stay green when none ran — the teeth, inverted (#717)";;
      detached)  err "soak.yml's soak-proved guard compares a value this job never binds to needs.soak-smoke.result: a constant reads the same on every night, so the guard cannot see a smoke that never ran (#717)";;
      crowded)   err "soak.yml's soak-proved guard judges more than the one comparison of needs.soak-smoke.result with success, so a second clause can neuter it in silence: keep the guard's if a single test (#717)";;
      toothless) err "soak.yml's soak-proved guard reports what it found without ending the run: its failing branch has no nonzero exit, so a nightly with no smoke prints an annotation and stays green (#717)";;
      *)         err "soak.yml's soak-proved guard's verdict could not be read ('$gv'): the step that decides whether the smoke ran is not a shape the map can check, and an unchecked guard is an absent one (#717)";;
    esac
  fi
  # 6b. no run of ci.yml pays for the nightly's benchmark of the dedup core. 'scale_check::core_scale'
  #     (src/scale_check.rs) is the sweep .github/workflows/nightly.yml's 'scale' job exists to MEASURE,
  #     in release and on the schedule; its leg in this file is 'none', so rule 5 never asks a pull
  #     request to run it, and the three debug steps that take the whole lib binary -- unit, features and
  #     nodefault -- each carry '--skip scale_check::core_scale'. It came back once: the library-shape job
  #     was written without that skip, and one debug run of the sweep is 823 s of an 841 s lib run locally
  #     and 15-22 min of that job's 25-minute cap in CI -- two runs died at the cap and turned two green
  #     PRs red (runs 49325750656 of #773 and 49474327750 of #778, measured 2026-12-14/15). Rule 6 keeps
  #     the 30-minute SOAK off a pull request the same way; this keeps the benchmark off. A step that runs
  #     the lib binary without --exact runs everything its filters select, so it has to skip the
  #     benchmark; a step that pins its tests with --exact states on its own line what it runs (that is
  #     the shape of nightly.yml's 'scale' run, on the benchmark itself), and a filter that cannot match
  #     the name never reaches it. What is refused here is exactly the shape that cost those two PRs: an
  #     unfiltered lib run whose skip list forgot the benchmark. invocations() reads the step bodies that
  #     live under scripts/ as well, so moving a step out of ci.yml does not move it out of this rule --
  #     and it reads scripts/coverage.sh as the nightly coverage workflow's unit category (that script
  #     runs every suite through its own ci_run helper, which no reader of ci.yml sees), because
  #     `coverage.sh --unit` runs the SAME whole lib binary the `unit tests` job does: the benchmark
  #     belongs out of that number for the same reason it belongs out of this one, and a skip lost from
  #     there is 13 instrumented minutes of a 30-minute job that buys no line the unit tests do not
  #     already reach. The check under the loop pins the REACH of it: a rule that guards a run it can no
  #     longer read guards nothing.
  # The judgement is awk over the same record rules 3 and 5 read: a filter or a skip is a SUBSTRING of
  # the test name to libtest, so "does this step reach the benchmark" and "does its skip stop it" are both
  # substring questions, and a step with no filters and no skip is the one that costs a pull request 15
  # minutes. awk emits the (job, step) of each offender, joined by a tab that cannot collapse in `read`.
  local lbad lb lstp
  lbad=$(invocations "coverage.yml's unit category" scripts/coverage.sh | awk -F'\t' -v T=scale_check::core_scale '
      $2 != "lib" || $3 == 1 { next }                                        # --exact: it names what it runs
      { sel = 0
        if ($4 == "") sel = 1                                                 # no filter: the whole binary
        else { n = split($4, F, " "); for (i = 1; i <= n; i++) if (index(T, F[i])) sel = 1 }
        if (!sel) next
        hit = 0; m = split($5, S, " "); for (i = 1; i <= m; i++) if (index(T, S[i])) hit = 1
        if (hit) next
        printf "%s\t%s\n", $1, ($6 == "" ? $1 : $6) }')
  while IFS=$'\t' read -r lb lstp; do
    [ -n "$lb" ] || continue
    err "the '$lb' job's step '$lstp' runs the lib test binary without --exact and with nothing filtering scale_check::core_scale out, so every pull request pays for the nightly's benchmark of the dedup core: src/scale_check.rs is measured in release by .github/workflows/nightly.yml's 'scale' job, its leg in this file is 'none', and one debug run of it is 15-22 min of a 25-minute job -- it timed the nodefault job out twice on 2026-12-14/15 (runs 49325750656 of #773, 49474327750 of #778). Add '--skip scale_check::core_scale' to the step, as unit, features and nodefault do, or pin what it runs with --exact"
  done <<<"$lbad"
  #     And the negative side of the coverage half: the reader has to still SEE that run, or the rule
  #     above guards a step it cannot read (the shape every rule here fears: a gate that reads nothing
  #     and stays green). One record with binary lib, its skip list naming the benchmark.
  invocations "coverage.yml's unit category" scripts/coverage.sh \
    | awk -F'\t' -v T=scale_check::core_scale '$2 == "lib" && $3 == 0 && index($5, T) { ok = 1 }
                  END { exit ok ? 0 : 1 }' \
    || err "scripts/coverage.sh --unit is no longer read as a run of the lib test binary that skips the scale_check::core_scale benchmark (either the skip came off that ci_run line, and the nightly coverage job would pay 13 instrumented minutes for a measurement its own report job makes in release, or the helper's shape changed and invocations()'s ci_run branch no longer matches it -- the rule above would then be guarding a run it cannot see)"
  # 7. the routes lv-super ruled on after the #449 guard PASS (ruling 2026-12-02): the shared dedup
  #    core (src/dedup/*) and the key-buffer sets (src/intset.rs) run under EVERY view on EVERY
  #    flavor, so a change to them must select at least the latest-LTS cells of every family AND the
  #    slow tier; the PostgreSQL dialect skips the MySQL flavor matrix (it is PostgreSQL-only) but
  #    must keep its pg jobs. Each pin: a path and the unit sets that satisfy it (one column per
  #    requirement, acceptable units separated by /; a path the map no longer routes anywhere fails
  #    too: select_units gives it `full`, which satisfies every set). Widening (groups, full) is
  #    fine; narrowing is lv-super's and the owner's decision, so this rule fails first, not a
  #    silent edit of the map.
  #    The last two pins are #482's S2a walsender transport: ci.yml's integration-pgsrc job is the
  #    ONLY place that test runs for real (its step "transport stream + ack", the floor's three pins
  #    pg17..pg19, with a require-by-name grep gate), so a diff of the suite or of the transport
  #    module that stopped
  #    selecting `pgsrc` would silently un-run it -- rule 2 catches that from the legs, this pin
  #    catches it from the path map, which is the half a reviewer edits.
  #    The next two pins are the S2c slot lifecycle (#57): tests/pgsrc_slot.rs is the only place the
  #    lifecycle meets a real server -- create, pg_replication_slots, drop, and the failover flag the
  #    HA rule of 2026-12-03 depends on -- and src/pgsrc/slot.rs is the code that suite proves, so
  #    both must keep selecting the job that has a PostgreSQL source: narrowed to `base` alone, a
  #    broken slot lifecycle would ship while integration-pgsrc stayed green.
  #    The next two pins are the S3a xid fence (#57): tests/pgsrc_fence.rs is the only place the
  #    live snapshot answers (NotYet for a held-open transaction, Unknown on a dead session) are
  #    observed on a real server, and src/pgsrc/fence.rs is the code that suite proves -- narrowed
  #    to base alone, a fence that always answered Exact would ship while integration-pgsrc stayed
  #    green (the vacuous-Exact class of bug this pin exists to catch).
  #    The next two pins are the S2e connect preflight (#57): tests/pgsrc_preflight.rs is the only
  #    place the five probes of src/pgsrc/preflight.rs meet a live catalog -- the publication columns,
  #    pg_publication_tables with its row filter and column list, pg_class.relreplident, the role
  #    attributes -- and src/pgsrc/preflight.rs is the module that suite proves, so neither may ever
  #    stop selecting the job that has a PostgreSQL source: narrowed to `base` alone, a probe reading
  #    the wrong catalog row would ship while integration-pgsrc stayed green.
  #    S2i's two pins are the slot gauges (#57): tests/pgsrc_metrics.rs is the only place the two
  #    numbers /metrics carries for a slot are compared with the server that owns the slot -- the acked
  #    position with that slot's confirmed_flush_lsn, the published gap with the server's own WAL end,
  #    and the bound the warning names with what pg_settings prints for max_slot_wal_keep_size on a
  #    session that carries it -- and src/pgsrc/stream.rs is the module that publishes them. Neither
  #    may ever stop selecting the job with a PostgreSQL source: narrowed to `base` alone, a gauge
  #    measuring the wrong session, or a warning firing per measurement instead of per crossing, would
  #    ship while integration-pgsrc stayed green.
  #    The next two pins are #491's compose gates (Fixes #489): scripts/ci-compose-pull.sh and
  #    scripts/ci-compose-require-up.sh stand in front of the first test step of the jobs that boot
  #    servers -- in this workflow 14 jobs pull their images through the first and 11 gate their
  #    test steps on the second (e2e, galera114-rsu and gr84-mp carry the pull only, exactly as on
  #    main). A change to either must therefore run all of them, so the route is `full`: narrowed
  #    to `base` here, a broken gate would ship while every job it guards stayed green. lint runs
  #    both --self-tests.
  #    The next two pins are the S4f copy-set flag leg (#57): tests/pgsrc_flags.rs is the only place
  #    the copy-set SourceCaps answers (Flavor::Postgres::caps, src/source/postgres/mod.rs) are
  #    checked against what a real server does -- the catalog side asks pg_catalog, the stream side
  #    decodes pgoutput and compares the message to the flag -- so neither may ever stop selecting
  #    the job that has a PostgreSQL source: narrowed to `base` alone, a flag that quietly flipped
  #    (two_phase set for a slot created without it, old_image claimed for a table published with
  #    no FULL replica identity) would ship while integration-pgsrc stayed green -- the vacuous-flag
  #    class of bug the #57 audit exists to catch.
  local pin_path pin_need pin_u pin_req pin_x pin_hit
  #    The last pin is scripts/guard-mechanical.sh, the mechanical half of the generic guard: it runs as
  #    a step of `lint`, the job scripts/ci-cells.sh --required names for every code diff, so the route
  #    must keep containing that unit -- narrowed to `none`, a changed gate would ship having never run
  #    itself (the #667-class regressions it exists for would be invisible again; #664's pinned test
  #    paths became classes 2 and 5 of scripts/named-flakes-check.sh, whose own route keeps `base`).
  while read -r pin_path pin_need; do
    [ -n "$pin_path" ] || continue
    pin_u=$(select_units "$pin_path")
    for pin_req in $pin_need; do
      pin_hit=false
      for pin_x in ${pin_req//\// }; do
        case " $pin_u " in *" $pin_x "*) pin_hit=true;; esac
      done
      [ "$pin_hit" = true ] || err "$pin_path selects [$pin_u], which runs none of [$pin_req]: the map's comments and ci.yml's step for it say why it stays that wide (lv-super's ruling 2026-12-02, #482's integration-pgsrc leg)"
    done
  done <<'PINS'
src/dedup/mod.rs         lts/groups/full   slow/groups/full
src/intset.rs            lts/groups/full   slow/groups/full
src/dialect/postgres.rs  pg/pgall/full
tests/pgsrc_transport.rs pgsrc/full
src/pgsrc/transport.rs   pgsrc/full
tests/pgsrc_slot.rs      pgsrc/full
src/pgsrc/slot.rs        pgsrc/full
tests/pgsrc_fence.rs     pgsrc/full
src/pgsrc/fence.rs       pgsrc/full
tests/pgsrc_preflight.rs pgsrc/full
src/pgsrc/preflight.rs   pgsrc/full
tests/pgsrc_metrics.rs   pgsrc/full
src/pgsrc/stream.rs      pgsrc/full
tests/pgsrc_cursor.rs    pgsrc/full
src/source/postgres/cursor.rs pgsrc/full
tests/pgsrc_flags.rs     pgsrc/full
src/source/postgres/mod.rs pgsrc/full
scripts/ci-compose-pull.sh       full
scripts/ci-compose-require-up.sh full
scripts/guard-mechanical.sh      base/full
PINS
  # 8. `ci:full` on a DRAFT runs the comprehensive set (lv-super, 2026-12-03): the label is the author's
  #    way to get the full proof from the PR's OWN run, so a draft must not clear `heavy` under it (it
  #    did: a labelled draft ran lint, helm, unit tests, deny and features, and the author paid for a
  #    second, identical full run of the same sha with `gh workflow run`). The 30-minute soak is the one
  #    job the label never brings (rule 6 keeps it a manual run's).
  local d
  for d in 'src/engine.rs' ''; do
    sc=$(EVENT=pull_request DRAFT=true LABELS='["ci:full"]' scope <<<"$d" 2>/dev/null) \
      || die "--scope failed inside the self-test (ci:full on a draft)"
    grep -qx 'full=true' <<<"$sc"  || err "a draft pull request labelled ci:full did not get full=true"
    grep -qx 'heavy=true' <<<"$sc" || err "a draft pull request labelled ci:full did not get the heavy set: the label is the author's way to get the full proof from the PR's own run, and a draft must not clear it"
    [ "$(jq 'length' <<<"$(sed -n 's/^cells=//p' <<<"$sc")")" != 0 ] \
      || err "a draft pull request labelled ci:full got no integration cells"
    grep -qx 'soak30=false' <<<"$sc" || err "a draft pull request labelled ci:full got the 30-minute soak (rule 6: it stays a manual run's)"
  done
  # an UNLABELLED draft still gets the cheap fast scope: the label is the only thing that lifts a draft
  sc=$(EVENT=pull_request DRAFT=true LABELS='[]' scope <<<'src/engine.rs' 2>/dev/null) || die "--scope failed (a plain draft)"
  grep -qx 'heavy=false' <<<"$sc" || err "an unlabelled draft got the heavy set: a draft is the cheap WIP scope (the owner's rule of 2026-11-26)"
  # 8b. `ci:selected` on a DRAFT runs the PATH-SELECTED required set -- the ready pull request's set --
  #     so the required checks go green on the DRAFT and marking ready is COVERED by them (scripts/
  #     ci-cover.sh reuses the head's green run: ready ~1-2 min, not a second full run). It is NOT the
  #     comprehensive ci:full set (heavy stays true, but the cells are the path-selected ones), it never
  #     runs the 30-minute soak (rule 6), it runs the SAME cells a ready pull request of the same diff
  #     runs (that sameness is the whole point: the ready run reuses the draft's proof), a docs-only
  #     ci:selected draft still runs nothing heavy, and `ci:full` wins when both labels are present. A
  #     workflow_dispatch with `selected=true` (what ci-selected-label.yml and the lander fire) is the
  #     same path-selected set on the branch head, no soak; a plain workflow_dispatch is unchanged.
  local sel sel_r
  for files in 'src/engine.rs' 'src/analyze/build.rs src/dialect/mysql.rs' 'src/binlog.rs'; do
    sc=$(EVENT=pull_request DRAFT=true LABELS='["ci:selected"]' scope <<<"$files" 2>/dev/null) \
      || die "--scope failed inside the self-test (ci:selected on a draft)"
    grep -qx 'heavy=true'   <<<"$sc" || err "a draft pull request labelled ci:selected did not get the heavy set: the label is the lander's way to prove the required checks on the draft, and a draft must not drop them under it"
    grep -qx 'full=false'   <<<"$sc" || err "a draft pull request labelled ci:selected got the comprehensive set (full=true): the label runs the PATH-SELECTED set, not ci:full"
    grep -qx 'soak30=false' <<<"$sc" || err "a draft pull request labelled ci:selected got the 30-minute soak (rule 6: it stays a manual run's)"
    [ "$(jq 'length' <<<"$(sed -n 's/^cells=//p' <<<"$sc")")" != 0 ] \
      || err "a draft pull request labelled ci:selected of [$files] got no integration cells: it must run the path-selected set a ready pull request runs"
    # the cells are EXACTLY the ones a ready pull request of the same diff runs (the proof ready reuses)
    sc_r=$(EVENT=pull_request DRAFT=false LABELS='[]' scope <<<"$files" 2>/dev/null) \
      || die "--scope failed inside the self-test (the ready twin of ci:selected)"
    sel=$(jq -cS . <<<"$(sed -n 's/^cells=//p' <<<"$sc")"); sel_r=$(jq -cS . <<<"$(sed -n 's/^cells=//p' <<<"$sc_r")")
    [ "$sel" = "$sel_r" ] \
      || err "a draft pull request labelled ci:selected runs cells $sel but a ready pull request of the same diff [$files] runs $sel_r: the draft proof must be exactly the set the ready run will reuse (ci-cover matches them by name)"
  done
  # a docs-only ci:selected draft still runs nothing heavy: prose selects nothing
  sc=$(EVENT=pull_request DRAFT=true LABELS='["ci:selected"]' scope <<<'docs/guide.md' 2>/dev/null) \
    || die "--scope failed inside the self-test (docs-only ci:selected draft)"
  { grep -qx 'heavy=false' <<<"$sc" && grep -qxF 'cells=[]' <<<"$sc"; } \
    || err "a docs-only pull request labelled ci:selected ran the heavy set: prose selects nothing, so a ci:selected draft of a docs diff runs lint and unit tests only"
  # ci:full wins over ci:selected
  sc=$(EVENT=pull_request DRAFT=true LABELS='["ci:full","ci:selected"]' scope <<<'src/engine.rs' 2>/dev/null) \
    || die "--scope failed inside the self-test (ci:full + ci:selected)"
  grep -qx 'full=true' <<<"$sc" || err "a pull request labelled both ci:full and ci:selected did not take the comprehensive set (ci:full must win)"
  # a selected workflow_dispatch (the ci-selected-label / lander dispatch) runs the path-selected set, no soak
  sc=$(EVENT=workflow_dispatch SELECTED=true scope <<<"src/engine.rs" 2>/dev/null) \
    || die "--scope failed inside the self-test (a selected workflow_dispatch)"
  { grep -qx 'heavy=true' <<<"$sc" && grep -qx 'soak30=false' <<<"$sc" && grep -qx 'full=false' <<<"$sc"; } \
    || err "a selected workflow_dispatch did not get the path-selected set without the 30-minute soak: it is the lander's draft proof, not the comprehensive manual run"
  # a plain workflow_dispatch (no selected) is the full set of ci.yml — and no longer the 30-minute
  # soak: since #327 that smoke is soak.yml's job, so a manual run of THIS file has no manual-only
  # check left (scripts/ci-cover.sh's rule for it, and its self-test's case, read this same fact).
  sc=$(EVENT=workflow_dispatch scope <<<'' 2>/dev/null) \
    || die "--scope failed inside the self-test (a plain workflow_dispatch)"
  { grep -qx 'full=true' <<<"$sc" && grep -qx 'soak30=false' <<<"$sc"; } \
    || err "a plain workflow_dispatch lost the comprehensive set, or claimed the 30-minute soak: soak-smoke is soak.yml's job now (#327), so no run of ci.yml can have it (only the selected input changes the tier)"
  # A main push uses the path map only for a readable, non-empty prose diff. The workflow sets
  # PUSH_PATHS after checking BEFORE..SHA; tags and missing/zero/non-ancestor bases leave it false.
  files=$'docs/guide.md\nREADME.md'
  sc=$(EVENT=push PUSH_PATHS=true scope <<<"$files" 2>/dev/null) \
    || die "--scope failed inside the self-test (docs-only main push)"
  { grep -qx 'units=none' <<<"$sc" && grep -qx 'code=false' <<<"$sc" &&
    grep -qx 'heavy=false' <<<"$sc" && grep -qx 'full=false' <<<"$sc" &&
    grep -qxF 'cells=[]' <<<"$sc" && grep -qx 'e2e=false' <<<"$sc" &&
    grep -qx 'soak=false' <<<"$sc" && grep -qx 'cluster=false' <<<"$sc"; } \
    || err "a docs-only main push did not select only the prose scope"
  files=$'docs/nested/guide.md\nnotes.md'
  sc=$(EVENT=push PUSH_PATHS=true scope <<<"$files" 2>/dev/null) \
    || die "--scope failed inside the self-test (nested prose main push)"
  grep -qx 'units=none' <<<"$sc" || err "nested docs and a root Markdown file were not recognised as prose"
  files=$'docs/guide.md\nsrc/engine.rs'
  sc=$(EVENT=push PUSH_PATHS=true scope <<<"$files" 2>/dev/null) \
    || die "--scope failed inside the self-test (docs plus code main push)"
  grep -qx 'full=true' <<<"$sc" || err "a docs-plus-code main push did not keep the full run"
  for files in 'src/engine.rs' 'scripts'/example.md '.github/workflows/ci.yml' 'LICENSE' 'README'; do
    sc=$(EVENT=push PUSH_PATHS=true scope <<<"$files" 2>/dev/null) \
      || die "--scope failed inside the self-test (non-prose main push)"
    grep -qx 'full=true' <<<"$sc" || err "a non-prose main push [$files] did not keep the full run"
  done
  sc=$(EVENT=push PUSH_PATHS=true scope <<<'' 2>/dev/null) \
    || die "--scope failed inside the self-test (unavailable main push diff)"
  grep -qx 'full=true' <<<"$sc" || err "an unavailable main push diff did not fail closed to full"
  sc=$(EVENT=push PUSH_PATHS=false scope <<<'docs/guide.md' 2>/dev/null) \
    || die "--scope failed inside the self-test (main push without a readable diff)"
  grep -qx 'full=true' <<<"$sc" || err "a main push without PUSH_PATHS did not keep the full run"
  # 9. --names and --soak30-names: the check names a run of either file reports must come from the map,
  #    so the ids asked for must exist in ci.yml or soak.yml, the 30-minute names must be soak.yml's own
  #    soak-smoke names -- and they must never be a line of any --jobs set, which is what keeps a pull
  #    request's run from claiming the nightly's check. A typo here would silently un-name a check.
  local n
  for n in gr84-mp galera114-rsu soak-smoke soak-proved scope lint unit ci-ok; do
    [ -n "$(job_name "$n")" ] || err "--names $n prints nothing: $(yml_of_job "$n") has no named job '$n'"
  done
  local s30; s30=$(soak30_names)
  [ -n "$s30" ] || err "--soak30-names prints nothing: nothing could name the nightly's 30-minute smoke"
  [ "$(wc -l <<<"$s30")" = "$(wc -w <<<"$SOAK_FLAVORS")" ] \
    || err "--soak30-names prints $(wc -l <<<"$s30") lines for $(wc -w <<<"$SOAK_FLAVORS") flavors ($SOAK_FLAVORS)"
  local full_jobs; full_jobs=$(jobs_of full)   # rules 9 and 10 both read it (each --jobs call re-reads ci.yml)
  while read -r n; do
    if grep -qxF "$n" <<<"$s30"; then
      err "--jobs full names the 30-minute smoke ('$n'): rule 6, and scripts/ci-cover.sh lets a pull request cover a manual run only when no PR can run that check"
    fi
  done <<<"$full_jobs"
  # 10. the latest-LTS tier runs on main and on the nightly (lv-super's ruling of 2026-12-06, the
  #     owner's maximum-coverage and green-main rules). It used not to: `has` answers yes to EVERY
  #     unit for the literal `full`, so cells_json's `has lts && ! has groups` read a full set as
  #     "groups too" and cancelled the tier -- every push to main, every nightly, every manual run and
  #     every ci:full run got the mysql, mariadb, advisory and supervisor-off groups and no
  #     latest-LTS cell. The groups side asks has_unit now; this rule keeps both halves of the ruling:
  #       (a) every run that takes the comprehensive set gets the five latest-LTS cells -- shards A-E
  #           over the three LTS flavors, with the slow tier, because main runs every test and the
  #           fast tier is a pull request's -- in `--jobs full` (the names `ci ok` and
  #           scripts/ci-cover.sh read) and through the scope job for each event that runs full;
  #       (b) what a pull_request runs is the pinned table below: the units and the cells each path set
  #           ran BEFORE the fix. So the one thing the fix may change anywhere is the latest-LTS family
  #           in a set whose units are literally `full` (the `-` rows: their expectation is FULL_PRE,
  #           the comprehensive set as it was, plus that family). A row that fails is a pull request
  #           whose CI cost moved -- PR CI time is the owner's, so widening one of these sets is
  #           lv-super's and the owner's decision, made in its own PR and recorded in the row, never a
  #           side effect of editing the map (rule 7 says the same about the map's own routes);
  #       (c) ci.yml's header states the size of the comprehensive set, and it must be the number this
  #           script gives: that line is how a reviewer reads the cost of a push to main.
  #    The nightly (nightly.yml calling ci.yml on the schedule) has no row here on purpose: the schedule
  #    skips the scope job and every regular job with it, so it runs only the 30-minute soak, and the
  #    same main commit was proven by the push that landed it -- the push row is what makes the
  #    latest-LTS tier part of what main and the nightly run.
  local lts_shard lts_got lts_srv lts_tier ev e_dft e_lab e_files
  local pr_paths pr_u pr_c pr_u_want pr_c_want pr_want pr_sc pr_cells y_line y_n n_full
  local FULL_PRE PRCELLS
  norm() { tr ' ' '\n' | sed '/^$/d' | LC_ALL=C sort -u | paste -sd' ' -; }
  trim() { sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//'; }
  # a full run's cells BEFORE the fix: the four group tiers, and no latest-LTS cell (rule 10b)
  FULL_PRE='advisory:A advisory:B advisory:C advisory:CHAOS-advisory advisory:D mariadb:A mariadb:B mariadb:C mariadb:CHAOS-mariadb-1 mariadb:CHAOS-mariadb-2 mariadb:CHAOS-mariadb-3 mariadb:CHAOS-mariadb-4 mariadb:D mariadb:E mysql:A mysql:B mysql:C mysql:CHAOS-mysql-1 mysql:CHAOS-mysql-2 mysql:CHAOS-mysql-3 mysql:D mysql:E supervisor-off:A supervisor-off:B supervisor-off:C supervisor-off:CHAOS-supervisor-off supervisor-off:D'
  for lts_shard in A B C D E; do
    grep -qxF "integration (latest-lts group, shard $lts_shard)" <<<"$full_jobs" \
      || err "--jobs full does not name 'integration (latest-lts group, shard $lts_shard)': main, the nightly and a ci:full run would run no latest-LTS cell $lts_shard (lv-super's ruling of 2026-12-06)"
  done
  # each row: event | draft | labels | paths (space separated). The two pull_request rows carry the
  # ci:full label, which is how an author asks for the comprehensive set from the PR's own run.
  while IFS='|' read -r ev e_dft e_lab e_files; do
    ev=$(trim <<<"$ev"); e_files=$(trim <<<"$e_files")
    [ -n "$ev" ] || continue
    pr_sc=$(EVENT="$ev" DRAFT="$e_dft" LABELS="$e_lab" scope <<<"$(tr ' ' '\n' <<<"$e_files")" 2>/dev/null) \
      || die "--scope failed inside the self-test (rule 10a: event=$ev draft=$e_dft labels=$e_lab)"
    pr_cells=$(sed -n 's/^cells=//p' <<<"$pr_sc")
    lts_got=$(jq -r '[.[] | select(.group == "latest-lts") | .shard] | sort | join(",")' <<<"$pr_cells")
    lts_srv=$(jq -r '[.[] | select(.group == "latest-lts") | .servers] | unique | join("|")' <<<"$pr_cells")
    lts_tier=$(jq -r '[.[] | select(.group == "latest-lts") | .tier] | unique | join(",")' <<<"$pr_cells")
    [ "$lts_got" = "A,B,C,D,E" ] \
      || err "$ev (draft=$e_dft labels=$e_lab paths='$e_files') runs the latest-LTS cells [$lts_got], expected A,B,C,D,E: the comprehensive set runs the latest-LTS tier (lv-super's ruling of 2026-12-06)"
    [ "$lts_srv" = "$LTS" ] \
      || err "$ev (draft=$e_dft labels=$e_lab) runs the latest-LTS cells on [$lts_srv], expected the LTS flavors [$LTS]"
    [ "$lts_tier" = all ] \
      || err "$ev (draft=$e_dft labels=$e_lab) runs the latest-LTS cells at tier [$lts_tier]: the comprehensive set runs every test (the fast tier is the pull request's lts unit without slow)"
  done <<'LTSRUNS'
push|||src/engine.rs
workflow_dispatch|||
pull_request|true|["ci:full"]|src/engine.rs
pull_request|false|["ci:full"]|README.md
LTSRUNS
  # each row: paths (space separated) | the units the map gives them | their cells before the fix
  # (`none` = no cell, `-` = FULL_PRE plus the latest-LTS family, which is `full`)
  PRCELLS='
README.md docs/configuration.md           | none                                         | none
Makefile                                  | base                                         | none
src/stats.rs                              | base lts slow                                | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E
src/otel/config.rs                        | base lts                                     | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E
src/dedup/mod.rs src/intset.rs            | base lts slow pg                             | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E
src/analyze/build.rs src/dialect/mysql.rs | base groups pg multi                         | mariadb:A mariadb:B mariadb:C mariadb:D mariadb:E mysql:A mysql:B mysql:C mysql:D mysql:E
tests/common/mod.rs                       | base groups chaos2 soak pg multi             | mariadb:A mariadb:B mariadb:C mariadb:D mariadb:E mysql:A mysql:B mysql:C mysql:D mysql:E chaos2:CHAOS-chaos2
src/engine/stream.rs                      | base lts slow supoff chaos2 soak pg cluster pgsrc  | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E supervisor-off:A supervisor-off:B supervisor-off:C supervisor-off:CHAOS-supervisor-off supervisor-off:D chaos2:CHAOS-chaos2
src/binlog.rs                             | base groups chaos soak pg cluster            | mariadb:A mariadb:B mariadb:C mariadb:D mariadb:E mysql:A mysql:B mysql:C mysql:D mysql:E mariadb:CHAOS-mariadb-1 mariadb:CHAOS-mariadb-2 mariadb:CHAOS-mariadb-3 mariadb:CHAOS-mariadb-4 mysql:CHAOS-mysql-1 mysql:CHAOS-mysql-2 mysql:CHAOS-mysql-3
tests/soak.rs                             | base lts slow soak soak30                    | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E
tests/pgsrc_slot.rs                       | base lts pgsrc                               | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E
tests/pgsrc_cursor.rs                     | base lts pgsrc                               | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E
deploy/k8s/base/deployment.yaml           | base lts slow                                | latest-lts:A latest-lts:B latest-lts:C latest-lts:D latest-lts:E
Cargo.toml                                | full                                         | -
scripts/ci-cells.sh                       | full                                         | -
src/totally_new_module.rs                 | full                                         | -
'
  while IFS='|' read -r pr_paths pr_u_want pr_c_want; do
    [ -n "${pr_paths// /}" ] || continue
    pr_paths=$(trim <<<"$pr_paths")
    pr_u_want=$(norm <<<"$pr_u_want")
    pr_c_want=$(norm <<<"$pr_c_want")
    pr_sc=$(EVENT=pull_request DRAFT=false LABELS='[]' scope <<<"$(tr ' ' '\n' <<<"$pr_paths")" 2>/dev/null) \
      || die "--scope failed inside the self-test (rule 10b: '$pr_paths')"
    pr_u=$(norm <<<"$(sed -n 's/^units=//p' <<<"$pr_sc")")
    [ "$pr_u" = "$pr_u_want" ] \
      || err "a ready pull_request of [$pr_paths] selects units [$pr_u]; the row above records [$pr_u_want]: the map and its row move together, and a wider PR scope is lv-super's and the owner's call"
    case $pr_c_want in
      none) pr_want=;;
      -)    pr_want="$FULL_PRE";;
      *)    pr_want="$pr_c_want";;
    esac
    case " $pr_u " in
      *" full "*) pr_want="$pr_want $(for lts_shard in A B C D E; do printf 'latest-lts:%s ' "$lts_shard"; done)";;
    esac
    pr_c=$(sed -n 's/^cells=//p' <<<"$pr_sc" | jq -r '.[] | "\(.group):\(.shard)"' | norm)
    pr_want=$(norm <<<"$pr_want")
    [ "$pr_c" = "$pr_want" ] \
      || err "a ready pull_request of [$pr_paths] runs cells [$pr_c]; the row above records [$pr_want] (what these paths ran before the latest-LTS fix, plus the latest-LTS family for a full set): PR CI time is the owner's, so change a row in its own PR, with the reason"
  done <<<"$PRCELLS"
  y_line=$(grep -E 'the comprehensive set is [0-9]+ cells' "$CI_YML" | head -1)
  if [ "$(grep -cE 'the comprehensive set is [0-9]+ cells' "$CI_YML")" != 1 ]; then
    err "ci.yml must state the size of the comprehensive set in exactly one line ('the comprehensive set is N cells'): rule 10c pins it to what --cells full gives"
  else
    y_n=$(grep -oE 'comprehensive set is [0-9]+ cells' <<<"$y_line" | grep -oE '[0-9]+')
    n_full=$(cells_json full | jq length)
    [ "$y_n" = "$n_full" ] \
      || err "ci.yml says the comprehensive set is $y_n cells; --cells full gives $n_full (a push to main, a manual run and a ci:full pull request run exactly that): fix the line in ci.yml's header"
  fi
  # 11. the nightly throughput report (lv-super's brief of 2026-12-09, in the shape #622's scale check
  #     established): the ADVISORY nightly job that publishes the rates docs/performance.md cites from
  #     tests/bench_throughput.rs. It has one contract and four things that must stay true: it runs on
  #     the schedule and a manual run ONLY (never a pull request, never required), it is continue-on-error
  #     and depends only on build-release, it runs scripts/throughput-check.sh (the script that refuses to publish a run
  #     that cannot be trusted and holds no rate budget at all), and it measures the three legs of the
  #     flavor families in release, with the rounds the script is told to require. A job can drift out of
  #     every one of those without any test failing, which is what this rule is for: the report a doc
  #     cites is only as good as the gate that keeps saying what it measures.
  #     The last pins are the two halves the owner's brief separates: the nightly REPORT is advisory and
  #     costs a pull request nothing (base), while the suite's own CORRECTNESS gate stays a pull
  #     request's (the cells that run it for real), so a nightly that goes quiet cannot hide a broken
  #     throughput suite and a red nightly cannot block one.
  local nl tp tp_if want pin_u
  nl=.github/workflows/nightly.yml
  [ -f "$nl" ] || err "$nl is gone: the nightly, and the two advisory reports it runs itself, live there"
  local on_block
  on_block=$(awk '/^on:/ { f = 1 } f && /^[a-z]/ && !/^on:/ { exit } f { print }' "$nl" 2>/dev/null)
  [ -n "$on_block" ] || err "$nl has no readable on: block: rule 11 cannot say what triggers the nightly"
  case $on_block in
    *pull_request*) err "$nl's on: names pull_request: the nightly throughput table is the schedule's and a manual run's, NEVER a pull request's (the owner's brief: never on a pull request, never required)";;
  esac
  case $on_block in *schedule*) ;; *) err "$nl's on: has no schedule: the throughput table would never run unattended, so the number a doc cites would never be re-measured";; esac
  case $on_block in *workflow_dispatch*) ;; *) err "$nl's on: has no workflow_dispatch: a branch could not prove the throughput check before merge (the scale check of #622 has the same two triggers)";; esac
  tp=$(awk '/^  throughput:[[:space:]]*$/ { f = 1; next } f && /^  [^ #]/ { exit } f { print }' "$nl" 2>/dev/null)
  [ -n "$tp" ] || err "$nl has no throughput job: the nightly publishes no throughput table, so docs/performance.md has no run id to cite"
  grep -qxF '    continue-on-error: true' <<<"$tp" \
    || err "the nightly throughput job is not continue-on-error: an advisory report that cannot be trusted is an ::error:: to read, never a red that blocks (the owner: a slower number is never red)"
  grep -qxF '    needs: [build-release]' <<<"$tp" \
    || err "the nightly throughput job does not need build-release: its release binaries would come from a different run"
  tp_if=$(awk '/^  throughput:[[:space:]]*$/ { f = 1; next } f && /^  [^ #]/ { exit } f && /^    if:/ { sub(/^    if:[[:space:]]*/, ""); print; exit }' "$nl" 2>/dev/null)
  case $tp_if in *pull_request*) err "the nightly throughput job's if names pull_request ($tp_if): no pull request runs it";; esac
  # Each manual `*_only` input gates the other jobs: a branch that proves one report must not pay the
  # runner minutes of the others. A dropped gate is not wrong, it is just a nightly that costs more than
  # it was asked for, so nothing but this pin would ever notice.
  job_block() { awk -v key="  $1:" 'index($0, key) == 1 { f = 1; next } f && /^  [^ #]/ { exit } f { print }' "$nl"; }
  local jb j want_if block br
  for jb in 'scale:inputs.throughput_only != true' \
            'throughput:!cancelled() && inputs.scale_only != true' \
            'build-release:inputs.scale_only != true' \
            'soak:inputs.scale_only != true && inputs.throughput_only != true'; do
    j=${jb%%:*}; want_if=${jb#*:}
    block=$(job_block "$j")
    [ -n "$block" ] || { err "$nl has no $j job: rule 11 cannot check what a manual run of one report skips"; continue; }
    grep -qF -- "if: \${{ $want_if }}" <<<"$block" \
      || err "$nl's $j job is not gated by 'if: \${{ $want_if }}': a manual run of the other report(s) would run it anyway, so proving one advisory report pays for all three"
  done
  br=$(job_block build-release)
  grep -qxF '    continue-on-error: true' <<<"$br" \
    || err "the nightly release build is not advisory: a failed build must reach the throughput report"
  for want in 'cargo build --locked --release --bins --test bench_throughput' \
              'name: nightly-release-bins' 'release-bins/bench_throughput' 'release-bins/lazyview' \
              'if-no-files-found: error'; do
    grep -qF -- "$want" <<<"$br" \
      || err "the nightly release build lost '$want': the shared artifact would not contain both release binaries"
  done
  unset -f job_block 2>/dev/null || true
  for want in 'scripts/throughput-check.sh' '--summary "$GITHUB_STEP_SUMMARY"' '--leg' '--flavor' '--rounds 3' '--json' \
              'nightly-release-bins' 'release-bins/bench_throughput' \
              'LAZYVIEW_TEST_ENGINE_BIN: release-bins/lazyview' 'LAZYVIEW_TEST_BENCH_REPS: "3"' \
              'flavor: mysql97' 'flavor: mariadb123' 'leg: source' 'leg: pg' 'pg_dsn: pg19=' \
              'name: throughput-${{ matrix.name }}'; do
    grep -qF -- "$want" <<<"$tp" \
      || err "the nightly throughput job lost '$want': the table, the trust gate, the release build, the engine it spawns, the rounds it promises, the three legs or the artifact -- the report a doc cites is exactly this list"
  done
  # The REGRESSION half of the nightly (the owner's brief of 2026-12-13: "make sure mysql-like does not
  # get any degradation" while the PostgreSQL source work lands). `throughput-check.sh` holds no rate at
  # all, so a table that quietly halved would stay green forever; scripts/throughput-guard.sh is the
  # check that can see it, and each of these pins is one way that check could stop guarding without a
  # single test failing: no baseline path (nothing to compare), no `--legs` (gates nothing and prints
  # green), no `--cells` (it would judge a run that was never trusted), no re-measure (a red on one draw
  # — the noise rule is the whole reason 30 cells a night are usable), or no verdict in the artifact the
  # report job downloads (the owner would be told nothing). ONE step, by lv-super's ruling of 2026-12-13:
  # the guard drives its own second draw, so a workflow that grew a second measure-and-guard pass here
  # would be the design being wrong twice.
  for want in 'scripts/throughput-guard.sh' '--baseline scripts/throughput-baseline.tsv' \
              '--cells "$LV_TEST_LOGS/cells-${{ matrix.name }}.tsv"' \
              '--legs "${{ matrix.leg }}"' '--verdict "$LV_TEST_LOGS/guard-${{ matrix.name }}.verdict"' \
              '--issue-body' 'if: ${{ !cancelled() }}' \
              '--remeasure-cmd' 'release-bins/bench_throughput --exact' 'tee "$LV_GUARD_REMEASURE_LOG"' \
              'tmp/out/ci-test-logs/'; do
    grep -qF -- "$want" <<<"$tp" \
      || err "the nightly throughput job lost '$want': the guard, the committed band it gates on, the cells of the run it may judge, the leg it gates, the verdict the report job reads, or the second independent draw a red needs -- a guard that lost one of these still prints green"
  done
  # The report job: the red's only route to an owner. Advisory jobs that darken no gate are invisible
  # unless their finding arrives as an issue, so this pins the issue side of the contract (one label,
  # the one open issue, `issues: write` on this job alone) and the two lint steps that keep the guard
  # and the committed baseline honest.
  local tgr tgr_if
  tgr=$(awk '/^  throughput-guard-report:[[:space:]]*$/ { f = 1; next } f && /^  [^ #]/ { exit } f { print }' "$nl" 2>/dev/null)
  [ -n "$tgr" ] || err "$nl has no throughput-guard-report job: a confirmed regression would darken a step of a continue-on-error job and reach no owner (the brief: a red needs an owner)"
  grep -qF -- 'scripts/throughput-guard.sh --report guard-out' <<<"$tgr" \
    || err "the throughput-guard-report job does not ask the script what it found (--report): the decision of what counts as reportable has a self-test, and it is not in the workflow's bash"
  grep -qF -- 'pattern: throughput-*' <<<"$tgr" \
    || err "the throughput-guard-report job downloads no throughput-* artifacts: it would report on the verdicts of runs that never uploaded them"
  grep -qF -- 'gh issue create' <<<"$tgr" \
    || err "the throughput-guard-report job opens no issue: a confirmed regression that nobody is told about is a guard that stopped guarding"
  grep -qF -- 'gh issue comment' <<<"$tgr" \
    || err "the throughput-guard-report job never comments on an open issue: a weeks-long regression would open one issue a night"
  grep -qF -- '      issues: write' <<<"$tgr" \
    || err "the throughput-guard-report job has no issues: write: it cannot open the issue it exists for"
  grep -qF -- '    needs: [throughput]' <<<"$tgr" \
    || err "the throughput-guard-report job does not need throughput: it would read artifacts of a run that measured nothing"
  # positive pin, not a substring ban: this job's `if` EXCLUDES pull requests in so many words, so the
  # string pull_request has to appear — what must not drift is the exclusion itself (and `on:` of this
  # workflow has no pull_request trigger at all, which the rule above already pins).
  tgr_if=$(awk '/^  throughput-guard-report:[[:space:]]*$/ { f = 1; next } f && /^  [^ #]/ { exit } f && /^    if:/ { sub(/^    if:[[:space:]]*/, ""); print; exit }' "$nl" 2>/dev/null)
  grep -qF -- "github.event_name != 'pull_request'" <<<"$tgr_if" \
    || err "the throughput-guard-report job no longer excludes pull requests (its if is [$tgr_if]): no pull request runs the nightly, and a branch's numbers are not a baseline of anything"
  for want in 'scripts/throughput-guard.sh --self-test' 'scripts/throughput-guard.sh --validate-baseline scripts/throughput-baseline.tsv'; do
    grep -qF -- "$want" "$CI_YML" \
      || err "ci.yml's lint job lost '$want': the band's rules and the committed baseline's self-consistency are proven nowhere else, and both fail silently (a guard that gates nothing prints green)"
  done
  # the two files of the report cost a pull request the base jobs (they run no pull request job at all),
  # and the suite keeps its real correctness gate in the cells (a nightly that goes quiet must not be
  # able to hide a broken throughput suite).
  for want in "$nl" scripts/throughput-check.sh scripts/scale-check.sh scripts/throughput-guard.sh \
              scripts/throughput-baseline.tsv; do
    pin_u=$(select_units "$want")
    [ "$pin_u" = base ] \
      || err "$want selects [$pin_u]: the nightly reports run no pull request job, so the base jobs are the whole cost a change to them may cause -- widened, a typo in a report costs the comprehensive matrix; narrowed to none, scripts/throughput-check.sh --self-test stops running (lint is where it runs)"
  done
  local bu
  bu=$(select_units tests/bench_throughput.rs)
  case " $bu " in *" full "*|*" groups "*|*" lts "*) ;; *) err "tests/bench_throughput.rs selects [$bu], which runs no integration cell: the nightly report is advisory, and the pull request's correctness gate for this suite is the cell that runs it for real";; esac
  # one rustc per measurement: nightly.yml's own pins are ci.yml's (the scale job drifted to 1.100.0
  # beside ci.yml's 1.100.1 once, and a report measured by another compiler is not comparable). soak.yml
  # is read too since #327: its `soak-smoke` builds the engine the 30-minute smoke runs against, so a
  # drift there would mean the nightly's soak was proven by a compiler CI does not ship.
  local ci_tc nl_tc
  ci_tc=$(grep -m1 -E '^  RUST_TOOLCHAIN:' "$CI_YML" | sed -E 's/.*"([^"]+)".*/\1/')
  [ -n "$ci_tc" ] || err "ci.yml pins no env RUST_TOOLCHAIN: rule 11 cannot say what the nightly should build with"
  while read -r nl_tc; do
    [ -z "$nl_tc" ] && continue
    [ "$nl_tc" = "$ci_tc" ] \
      || err "$nl and $SOAK_YML build the nightly with rust $nl_tc while ci.yml pins $ci_tc: the same measurement made by two compilers"
  done < <(grep -hoE 'RUST_TOOLCHAIN: "[^"]+"' "$nl" "$SOAK_YML" 2>/dev/null | sed -E 's/.*"([^"]+)".*/\1/' | sort -u)
  # The wrapper is the entry point that proves the nightly's jobs from a branch: GitHub lets
  # `gh workflow run` reach a workflow file by name only once that file exists on the DEFAULT branch, so
  # before soak.yml's first merge the call below is the only way to its two advisory legs. A dropped
  # `with:` (or a dropped input) makes nightly.yml's `long_soak` box ask for the legs and silently get
  # the smoke only, which is the one coverage the split could lose without anything else noticing.
  # #717 pins the COERCION, not the old text: `inputs` exists only for workflow_dispatch, so forwarding
  # the raw input hands the call a null on every other trigger, and a null for a `type: boolean` input is
  # refused before the called graph is created (`evaluate reusable workflow inputs:
  # .github/workflows/nightly.yml (Line: 323, Col: 18): Unexpected value ''`, schedule run 48846317597:
  # the wrapper's own 4 jobs green, soak.yml zero, no step failed). `== true` is the whole fix, so it is
  # what this needle asks for — a "cleanup" back to the bare input re-opens the issue silently.
  local soak_call
  soak_call=$(awk '/^  soak:[[:space:]]*$/ { f = 1; next } f && /^  [^ #]/ { exit } f { print }' "$nl")
  grep -qF -- 'long_soak: ${{ inputs.long_soak == true }}' <<<"$soak_call" \
    || err "$nl's soak job does not forward the box COERCED ('long_soak: \${{ inputs.long_soak == true }}') to $SOAK_YML: the bare \${{ inputs.long_soak }} is null on the schedule, and GitHub then refuses the whole call, so the nightly runs no soak at all (#327, #717)"
  grep -qE '^      long_soak:$' <<<"$on_block" \
    || err "$nl declares no long_soak workflow_dispatch input: $SOAK_YML's box would have nothing to forward, and the legs would be unreachable from a branch"
  # 12. one upload per archive and none for all; each job downloads its own; every cell run and every
  #     suite an integration step runs has an archive; with the manifest, every archived suite is built.
  local bg bgn bgs bdl bup bj bn binv bcell
  bg=$(bin_groups)
  bdl=$(awk '/^jobs:/ { j = 1; next }
    j && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { id = $1; sub(/:$/, "", id); next }
    j && /^[[:space:]]+name:[[:space:]]+test-bins/ { n = $0; sub(/^[[:space:]]+name:[[:space:]]+/, "", n); sub(/[[:space:]]+$/, "", n); print id "\t" n }
    j && /with: \{name: test-bins/ { n = $0; sub(/.*with: \{name: /, "", n); sub(/,.*/, "", n); print id "\t" n }' "$CI_YML" | sort -u)
  bup=$(awk -F'\t' '$1 == "build-tests" { print $2 }' <<<"$bdl")
  while IFS=$'\t' read -r bgn bgs; do
    [ -n "$bgs" ] || err "the archive test-bins-$bgn holds no suite: --bin-groups names a group whose steps exec nothing from the artifact (drop the group, or its job lost its ci-run-binaries.sh lines)"
    grep -qxF "test-bins-$bgn" <<<"$bup" || err "build-tests uploads no test-bins-$bgn: its job would wait on an artifact that never comes (one upload-artifact step per archive of --bin-groups)"
    case $bgn in
      integration-*) grep -qxF 'integration	test-bins-integration-${{ matrix.run }}' <<<"$bdl" \
        || err "the integration cells do not download test-bins-integration-\${{ matrix.run }}: the archives of the cells are per run";;
      cluster)
        for bj in failover-async galera114 pxc84 gr84; do
          grep -qE "^${bj}[[:space:]]+test-bins-cluster$" <<<"$bdl" \
            || err "cluster lane $bj does not download test-bins-cluster: all four lanes use the shared archive"
        done;;
      *) grep -qxF "$bgn	test-bins-$bgn" <<<"$bdl" || err "job $bgn does not download test-bins-$bgn, its own archive (or it is no job of $CI_YML any more: drop it from ARCHIVE_JOBS)";;
    esac
  done <<<"$bg"
  while IFS=$'\t' read -r bj bn; do
    [ -n "$bj" ] && [ "$bj" != build-tests ] || continue
    case $bj in
      integration) [ "$bn" = 'test-bins-integration-${{ matrix.run }}' ] || err "the integration cells download '$bn': their archive is test-bins-integration-\${{ matrix.run }}";;
      failover-async|galera114|pxc84|gr84)
        [ "$bn" = test-bins-cluster ] && grep -qE '^cluster[[:space:]]' <<<"$bg" \
          || err "cluster lane $bj downloads '$bn': expected the shared test-bins-cluster archive";;
      *) [ "$bn" = "test-bins-$bj" ] && grep -q "^$bj	" <<<"$bg" || err "job $bj downloads '$bn': a job downloads only its own archive, test-bins-<job id>, and its id is in ARCHIVE_JOBS";;
    esac
  done <<<"$bdl"
  grep -qxF test-bins <<<"$bup" && err "build-tests still uploads the one archive for every job (test-bins): each job downloads its own test-bins-<group>"
  for r in $(cells_json full | grep -oE '"run":"[^"]*"' | cut -d'"' -f4 | sort -u); do
    case " $CELL_RUNS " in *" $r "*) ;; *) err "the cells have run '$r', which has no archive (CELL_RUNS / cell_archive)";; esac
  done
  bcell=" $(awk -F'\t' '$1 ~ /^integration-/ { print $2 }' <<<"$bg" | tr '\n' ' ') "
  for binv in $(invocations | awk -F'\t' '$1 == "integration" && $7 == "run" { print $2 }' | sort -u); do
    case $bcell in *" $binv "*) ;; *) err "an integration step runs suite $binv, which no cells' archive holds (cell_archive): that step would refuse it";; esac
  done
  [ $rc = 0 ] && echo "ci-cells self-test: ok ($(rules | wc -l) path rules, $(legs | wc -l) legs, $(git ls-files src tests | wc -l) tracked src/tests paths${manifest:+, every test of $(grep -c . "$manifest") binaries placed})"
  return $rc
}

case ${1:-} in
  --select) shift; select_units "$@";;
  --cells) shift; cells_json "$@";;
  --blocking-dsns) blocking_dsns;;
  --jobs) shift; jobs_of "$@";;
  --names) shift; for j in "$@"; do job_name "$j"; done;;
  --nightly-jobs) echo $NIGHTLY_JOBS;;   # the job ids of soak.yml, the graph nightly.yml calls (#327)
  --soak30-names) soak30_names;;
  --required) [ $# -eq 3 ] || die "usage: --required BASE HEAD"; required "$2" "$3";;
  --scope) scope;;
  --binaries) [ $# -eq 2 ] || die "usage: --binaries RUN"; binaries "$2";;
  --bin-groups) bin_groups;;
  --suite-map)
    if [ $# -eq 3 ]; then suite_map "$2" "$3"; elif [ $# -eq 2 ]; then suite_map "$2"; else die "usage: --suite-map MAP [ARTIFACT]"; fi;;
  --skips) skips;;
  --explain) shift; explain "$@";;
  --self-test) shift; self_test "$@";;
  --self-test-manifest)
    shift
    [ $# -eq 1 ] || die "usage: --self-test-manifest MANIFEST"
    self_test_manifest "$1"
    echo "ci-cells manifest self-test: ok ($(grep -c . "$1") binaries placed)"
    ;;
  *) sed -n '2,20p' "$0" >&2; exit 2;;
esac
