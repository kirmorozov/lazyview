#!/usr/bin/env bash
# Production line coverage of lazyview: an instrumented build (-C instrument-coverage), the lib tests, then every
# integration test binary against each server of LAZYVIEW_TEST_DSNS, one server at a time (as CI runs them), merged
# with the toolchain's llvm-profdata / llvm-cov (rustup component llvm-tools).
# The figure counts production code only: tests/, test-only files and inline #[cfg(test)] modules are excluded
# (the ONE rule lives in IGN below plus the cfg(test) line ranges of scripts/coverage-summary.py;
# docs/development.md "Coverage").
# Tests that need more than one server, a server of their own, or GLOBAL changes skip unless the matching
# LAZYVIEW_TEST_* variables are set (docs/development.md "Coverage").
#
# Two callers, ONE method (owner 2026-12-06: the nightly CI figure and the local one must be the same measurement):
#
#   scripts/coverage.sh [--lib-only]                 the LOCAL one-shot: build instrumented, run the lib tests and
#                                                    every suite on LAZYVIEW_TEST_DSNS, merge, report.
#   scripts/coverage.sh --build <dir>                CI only: the instrumented build of the engine binary, the lib
#                                                    tests and every tests/*.rs binary, laid out as <dir>/cov-bins
#                                                    exactly like the `build-tests` artifact of ci.yml (ci-manifest.tsv
#                                                    + deps/ + lazyview), so every run job of the nightly coverage
#                                                    workflow executes them with scripts/ci-run-binaries.sh.
#   scripts/coverage.sh --cell <run>                 CI only: one integration cell's suites (the shard `run` of
#                                                    scripts/ci-cells.sh: a b c d excl chaos) with LLVM_PROFILE_FILE
#                                                    set, so the cell's .profraw set lands under $COV_PROF.
#   scripts/coverage.sh --unit                       CI only: the lib + bin unit tests, once, profiled into $COV_PROF.
#   scripts/coverage.sh --legs <kind>                CI only: the legs ci.yml runs as single jobs (pg-target,
#                                                    pg-multi, pg-source, multi), profiled into $COV_PROF.
#   scripts/coverage.sh --merge-report <cat> <bins> <out> <suites> <profdir>...
#                                                    CI only: merge one category's .profraw sets (combined names
#                                                    both) and report them: cov.lcov, html/, summary-<cat>.json,
#                                                    report-<cat>.md in <out>.
#   scripts/coverage.sh --summary <outdir> [prev]    CI only: the nightly's three numbers for the job summary, with
#                                                    the deltas against the previous night and the below-bar warning.
#   scripts/coverage.sh --self-test                  the fixtures of the two modes above (no cargo, no llvm, no
#                                                    server); `lint` runs it, as it runs every other scripts/*.sh
#                                                    self-test.
#
# Categories (owner 2026-12-06: "publishing 3 is ok"): all three numbers come from the SAME instrumented build, and
# each keeps its own .profraw set and its own llvm-profdata file:
#   integration  the headline: the integration suites only, against real servers -- no lib/unit test in the number,
#   unit         the lib + bin unit tests only,
#   combined     both sets, which is the shape the owner's 90 % bar of 2026-11-05 was measured on (so the warning
#                guards this one, and this one only).
#
# What a CI run job does NOT do is gate anything: a suite that fails prints its result and a ::warning::, and the
# lines it executed are still in the .profraw set (the job packs and uploads it under `if: always()`). The nightly
# coverage workflow is advisory by construction; the only thing that makes one of its run jobs red is the workflow
# itself being broken -- no servers up, or no .profraw written at all (count_prof below), because those two turn
# the number into a lie rather than a measurement.
#
# Output of the local run: target/coverage/{report.md,summary.json,cov.lcov,html/,logs/}. CARGO_BUILD_JOBS defaults
# to 1 there: instrumented builds of the lazyview crate need much more memory than plain ones. The CI build job
# does the same deliberately: 2 jobs, not the runner's 4 vCPU (see mode_build).
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD

# THE exclusion rule, shared by every report this script makes (both sides of the fraction: the instrumented
# denominator and the covered numerator). The paths CI compiles are absolute, so the patterns stay unanchored;
# `/tests/` is the whole integration corpus and any test-only directory, and the three analyzer files are the
# analyzer's by-design test-only modules. Inline #[cfg(test)] modules cannot be dropped by a path -- they sit
# INSIDE a production file -- so scripts/coverage-summary.py removes their line ranges by brace matching over the
# source tree, which is what makes "the unit half adds no test code to the integration number" true and not
# merely intended.
IGN='(/\.cargo/|/rustc/|/tests/|/src/analyzer/(tests|tests_rename|rename)\.rs$)'

usage() { sed -n '2,48p' "$0" >&2; exit 2; }

# llvm-profdata / llvm-cov come from the pinned toolchain, never from an apt-get of a floating llvm.
tools_dir() {
  local d
  d=$(rustc --print sysroot)/lib/rustlib/$(rustc -vV | sed -n 's/^host: //p')/bin
  [ -x "$d/llvm-profdata" ] && [ -x "$d/llvm-cov" ] \
    || { echo "::error::llvm-tools missing: rustup component add llvm-tools --toolchain \$RUST_TOOLCHAIN" >&2; exit 1; }
  echo "$d"
}

# SERVERS ("flavor:port flavor:port ...", the matrix value ci.yml's integration job carries) -> the harness's
# label=dsn list of tests/common/mod.rs:164. Every server of the group is named, so scenario() runs each test
# against all of them in parallel -- exactly how the group cells of ci.yml run them.
group_dsns() {
  local out=() s
  for s in ${SERVERS:-}; do out+=("${s%%:*}=mysql://lv:lv@127.0.0.1:${s##*:}/lvtest"); done
  (IFS=,; echo "${out[*]}")
}
# One server's DSN (a chaos cell's single flavor; the per-flavor loops of ddl and exclusive).
dsn_one() { local s=$1; echo "${s%%:*}=mysql://lv:lv@127.0.0.1:${s##*:}/lvtest"; }

# The host port docker-compose.test.yml maps for one service, read off its `ports: ["127.0.0.1:35433:5432"]` line.
# The compose file is the ONE definition of the server matrix (scripts/ci-cells.sh says as much for the flavors),
# so the PostgreSQL legs below name SERVICES and read their ports here rather than repeating a port table that
# would drift the day a service is re-pinned or its port moved.
port_of() {
  local svc=$1 p
  p=$(awk -v s="$svc" '
        $0 ~ "^  " s ":[[:space:]]*$" { inb = 1; next }
        inb && /^  [^ #]/            { exit }
        inb && /127\.0\.0\.1:[0-9]+:/ {
          if (match($0, /127\.0\.0\.1:[0-9]+:/)) { p = substr($0, RSTART + 12, RLENGTH - 13); print p; exit } }' \
        docker-compose.test.yml)
  [ -n "$p" ] || { echo "::error::docker-compose.test.yml maps no host port for service '$svc'" >&2; exit 1; }
  echo "$p"
}

# One line per suite run, into the file that travels with the .profraw set: the report job prints all of them in
# one table, so a suite that went red or never ran is visible in the same place the number is.
note_suite() { # <name> <rc> <log>
  local name=$1 rc=$2 log=$3 line
  line=$(grep -E '^test result' "$log" 2>/dev/null | tail -1)
  # ONE file per job, named by COV_TAG: every cell of a category unpacks into the SAME directory in the report
  # job, so a shared name would leave only the last cell's list and hide which suites actually ran.
  printf '%s\trc=%s\t%s\n' "$name" "$rc" "${line:-no test result line}" >> "$COV_PROF/suite-summary-$COV_TAG.txt"
}

# ---- the local one-shot (the shape docs/development.md "Coverage" documents) --------------------------------
main_local() {
  local lib_only=0
  [ "${1:-}" = --lib-only ] && lib_only=1
  [ $lib_only = 1 ] || [ -n "${LAZYVIEW_TEST_DSNS:-}" ] || { echo "set LAZYVIEW_TEST_DSNS (or pass --lib-only)"; exit 1; }
  local T=$ROOT/target/coverage/target O=$ROOT/target/coverage TOOLS
  TOOLS=$(tools_dir)
  rm -rf "$O/prof" "$O/logs"; mkdir -p "$O/prof" "$O/logs"
  export COV_PROF=$O/prof COV_TAG=local
  CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-1} CARGO_TARGET_DIR=$T RUSTFLAGS="-C instrument-coverage" \
    cargo test --no-run --locked --lib --tests --message-format=json > "$O/build.json"
  python3 - "$O/build.json" > "$O/bins.txt" <<'EOF'
import json, sys
for line in open(sys.argv[1]):
    try:
        m = json.loads(line)
    except ValueError:
        continue
    if m.get("reason") == "compiler-artifact" and m.get("executable"):
        k = m["target"]["kind"]
        print("lib" if "lib" in k else "bin" if "bin" in k else "test", m["target"]["name"], m["executable"])
EOF
  export LLVM_PROFILE_FILE="$O/prof/%4m.profraw"
  : > "$COV_PROF/suite-summary-$COV_TAG.txt"
  local summary=$O/logs/summary.txt; : > "$summary"
  run() { # name exe [env...]
    local name=$1 exe=$2; shift 2
    if env "$@" "$exe" --test-threads="${TEST_THREADS:-2}" > "$O/logs/$name.log" 2>&1; then rc=0; else rc=$?; fi
    echo "$name rc=$rc $(grep -E '^test result' "$O/logs/$name.log" | tail -1)" | tee -a "$summary"
    note_suite "$name" "$rc" "$O/logs/$name.log"
  }
  run lib "$(awk '$1=="lib"{print $3}' "$O/bins.txt" | head -1)"
  if [ $lib_only = 0 ]; then
    IFS=, read -ra servers <<< "$LAZYVIEW_TEST_DSNS"
    while read -r kind name exe; do
      [ "$kind" = test ] || continue
      for s in "${servers[@]}"; do run "$name-${s%%=*}" "$exe" LAZYVIEW_TEST_DSNS="$s"; done
    done < "$O/bins.txt"
  fi
  collect_engine_profraw "$O/prof"
  merge_prof "$O/cov.profdata" "$O/prof"
  local objs=(); while read -r kind name exe; do objs+=(--object "$exe"); done < "$O/bins.txt"
  TOOLS=$(tools_dir)
  "$TOOLS/llvm-cov" export -format=lcov -instr-profile "$O/cov.profdata" "${objs[@]}" \
    -ignore-filename-regex="$IGN" > "$O/cov.lcov"
  "$TOOLS/llvm-cov" show -format=html -output-dir "$O/html" -instr-profile "$O/cov.profdata" "${objs[@]}" \
    -ignore-filename-regex="$IGN" > /dev/null 2>&1
  python3 scripts/coverage-summary.py "$O/cov.lcov" "$ROOT" "$(git rev-parse HEAD 2>/dev/null || echo unknown)" \
    "${LAZYVIEW_TEST_DSNS:-lib tests only}" "$summary" > "$O/report.md"
  grep -m1 'Production line coverage' "$O/report.md"
}

# ---- CI: the instrumented build, laid out like the build-tests artifact -------------------------------------
mode_build() {
  local out=${1:?usage: coverage.sh --build <dir>}
  mkdir -p "$out/cov-bins/deps"
  # The same flags the local run uses (they ARE the 2026-11-05 method), and the same debuginfo decision as
  # build-tests made in #484: no debug info in the compile (DEBUG=0) plus --strip-debug on the artifacts, which
  # is what keeps the artifact near the size the download steps of ci.yml are tuned for. The coverage mapping is
  # not DWARF: it lives in the .llvm_prf_* / .profdata sections that --strip-debug keeps, which is why llvm-cov
  # still resolves every line -- the local method has always built with DEBUG=0 and still reported lines.
  #
  # 2 jobs, not the 4 a runner's vCPU count would suggest: -C instrument-coverage makes every rustc peak much
  # higher (proving this on the host, CARGO_BUILD_JOBS=4 had the lazyview lib's rustc SIGKILLed at 111 s; the
  # local one-shot has always built with 1 job for the same reason, and the host shares 62 GB with ten servers).
  # The instrumented dependency tree is its own cache, so the second night onward pays only for the crate, and
  # 2 jobs costs minutes on a step whose bound is a hang guard, not a tight budget.
  export RUSTFLAGS="-C instrument-coverage" CARGO_INCREMENTAL=0
  export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
  export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2}
  export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$ROOT/cov-target}
  # The engine binary (the harness spawns it: LAZYVIEW_TEST_ENGINE_BIN) is instrumented too, or the production
  # code that only ever runs inside the engine would read 0 %. The harness starts it as a child process, so it
  # inherits LLVM_PROFILE_FILE and writes its own .profraw beside the suite's (%p in the pattern keeps one file
  # per process: an engine killed by a crash test loses only ITS counters, and never another process's).
  cargo build --locked --bins
  cargo test --no-run --locked --message-format=json > "$out/build.json"
  # ci-manifest.tsv, one line per suite ("<name>\t<exe>", workspace-relative): the format of ci.yml's build-tests
  # artifact, so the run jobs need no new runner -- scripts/ci-run-binaries.sh reads these binaries as written.
  jq -r 'select(.reason == "compiler-artifact" and .executable != null and .profile.test == true)
         | [(if .target.kind == ["lib"] then "lib" else .target.name end), .executable] | @tsv' \
    "$out/build.json" | sort -u -k1,1 > "$out/cov-bins/ci-manifest.tsv"
  local name exe
  while IFS=$'\t' read -r name exe; do
    [ -n "$name" ] || continue
    cp "$exe" "$out/cov-bins/deps/$(basename "$exe")"
    printf '%s\t%s\n' "$name" "cov-bins/deps/$(basename "$exe")"
  done < "$out/cov-bins/ci-manifest.tsv" > "$out/cov-bins/ci-manifest.new"
  mv "$out/cov-bins/ci-manifest.new" "$out/cov-bins/ci-manifest.tsv"
  [ -s "$out/cov-bins/ci-manifest.tsv" ] \
    || { echo "::error::ci-manifest.tsv is empty: the jq above matched no compiler-artifact in build.json" >&2; exit 1; }
  # The three categories are chosen BY NAME, so both unit-side names must exist or a number would silently
  # lose its whole side while still printing a percentage.
  grep -qE '^lib	' "$out/cov-bins/ci-manifest.tsv" \
    || { echo "::error::ci-manifest.tsv holds no 'lib' line: the unit category would measure nothing" >&2; exit 1; }
  grep -qE '^lazyview	' "$out/cov-bins/ci-manifest.tsv" \
    || { echo "::error::ci-manifest.tsv holds no 'lazyview' line (the bin target's unit tests)" >&2; exit 1; }
  cp "$CARGO_TARGET_DIR/debug/lazyview" "$out/cov-bins/lazyview"
  # Provenance: the report is a JOIN of two things -- the line data inside these binaries and the source tree the
  # report runs against (scripts/coverage-summary.py reads the tree to drop inline #[cfg(test)] ranges and to tell
  # a test-only file from a production one). Those two have to describe the same commit or the percentage is
  # quietly wrong, and nothing else would notice: a rebase between the build and the report is enough. So the
  # build records what it built, and --merge-report refuses the mismatch instead of printing it.
  git -C "$ROOT" rev-parse HEAD > "$out/cov-bins/SOURCE_SHA" 2>/dev/null || rm -f "$out/cov-bins/SOURCE_SHA"
  strip --strip-debug "$out/cov-bins/lazyview" "$out/cov-bins/deps/"*
  echo "cov-bins: $(wc -l < "$out/cov-bins/ci-manifest.tsv") suites, $(du -sb "$out/cov-bins" | cut -f1) bytes"
}

# Where every suite log is teed a second time, as in ci.yml's jobs (the step's own greps read the first copy,
# the artifact keeps this one). A job sets it; a local run gets the same path so nothing lands in the tree.
LV_TEST_LOGS=${LV_TEST_LOGS:-tmp/out/ci-test-logs}

# ---- the run side, shared by --cell, --unit and --legs -----------------------------------------------------
# Every suite runs through scripts/ci-run-binaries.sh (one binary at a time, no fail-fast, the slow-tier and
# child-only lists honoured) and every log is teed twice: once where the step's own greps read it, once under
# $LV_TEST_LOGS. A non-zero run is a ::warning:: and a line in suite-summary.txt, never a red job: the workflow
# is advisory, and the .profraw a failing suite wrote is still worth counting (see the header).
log_path() { printf '%s/%s\n' "$ROOT/$LV_TEST_LOGS" "$1"; }   # one copy per suite log, as in ci.yml's jobs
ci_run() { # <log> <suite>... -- <libtest args...>
  local log; log=$(log_path "$1"); shift
  local suites=()
  while [ $# -gt 0 ] && [ "$1" != -- ]; do suites+=("$1"); shift; done
  local rc=0
  set +o pipefail
  scripts/ci-run-binaries.sh "$manifest" "${suites[@]}" "$@" 2>&1 | tee "$log"
  rc=${PIPESTATUS[0]}
  set -o pipefail
  local s; for s in "${suites[@]}"; do note_suite "$s" "$rc" "$log"; done
  [ "$rc" = 0 ] || echo "::warning::${suites[*]}: $log exited $rc (the lines it did execute are in the .profraw set)"
  return 0
}
leg_gate() { # <label> <log name> [known-red file] -- chaos-gate.sh's verdict, advisory here
  local label=$1 log; log=$(log_path "$2"); local red=${3:-tests/integration-known-red.txt}
  scripts/chaos-gate.sh --label "$label" "$log" "$red" \
    || echo "::warning::$label: the known-red gate found a failure this run does not gate (advisory by construction)"
  return 0
}
count_prof() { # prove the job produced something: a lost LLVM_PROFILE_FILE must not read as a low percentage
  local n; n=$(find "$1" -name '*.profraw' -type f | wc -l)
  echo "$1: $n .profraw file(s)"
  [ "$n" -gt 0 ] \
    || { echo "::error::no .profraw under $1: the instrumented binaries wrote no profile (LLVM_PROFILE_FILE, or every test died before exit)" >&2; return 1; }
}

# The engine the harness spawns gets NO environment of its own: tests/common/engineproc.rs calls .env_clear()
# (a minimal, predictable world for the child: PATH, HOME, LANG and the test's explicit overrides), so
# LLVM_PROFILE_FILE never reaches it and its runtime library falls back to `default_<random>.profraw` in the
# CHILD's cwd -- which is the job's workspace root, because scripts/ci-run-binaries.sh runs a suite with no
# `cd`. Those files are the out-of-process engine's production counters, src/main.rs and the parts of
# src/engine.rs that only ever run in the real binary: left in the root they are simply lost, which is why the
# local one-shot reads src/main.rs at 0 %. Gathered here into the category's set instead. An engine a chaos test
# SIGKILLs writes nothing (the counters die with it), so the number stays a lower bound -- documented, the same
# way tmp/lv-coverage/run.sh documents it.
collect_engine_profraw() { # <profdir>
  local moved=0 f base dir=$1 d
  # Two search paths: the workspace root (the harness's cwd, which the engine child inherits) and, if the harness
  # was told to work somewhere else, that directory too -- LAZYVIEW_TEST_TMPDIR is where a job puts per-run state.
  for d in "$ROOT" "${LAZYVIEW_TEST_TMPDIR:-}"; do
    [ -n "$d" ] && [ "$d" != "$dir" ] && [ -d "$d" ] || continue
    for f in "$d"/default_*.profraw; do
      [ -e "$f" ] || continue
      base=$(basename "$f" .profraw)
      # COV_TAG goes into the name: the CFG hash in a default_<hash>_<n>_<m>.profraw is a property of the BINARY,
      # so two cells of the same category can produce the same name, and the report job unpacks them into one
      # directory -- without the tag the second would silently overwrite the first's counters.
      mv "$f" "$dir/engine-$base.${COV_TAG:-local}-$$.profraw" && moved=$((moved + 1))
    done
  done
  [ "$moved" = 0 ] || echo "gathered $moved engine .profraw file(s) (engineproc.rs env_clear: the child never sees LLVM_PROFILE_FILE)"
}

# ---- CI: one integration cell ------------------------------------------------------------------------------
# The three CI modes (--cell, --unit, --legs) all name their profile files `%p-%4m.$COV_TAG.profraw`:
#   %p     one file per process, so an engine a chaos test SIGKILLs loses only ITS counters, never another's;
#   $COV_TAG  the name is otherwise a function of pid and binary alone, and 21 runners hand out both freely.
#          The report job unpacks every cell's set into one category directory, so without the tag two cells can
#          write the same name and the second silently overwrites the first's counters -- the one failure of this
#          script that prints a confident wrong number instead of an error.
# The local one-shot above keeps its historical `%4m` pattern: it is one run on one machine, and its output
# layout is what tmp/out/lv-coverage/*/ reports were built from.
# The cell runs the suites of ITS shard exactly as ci.yml's integration job does -- the shard's binaries from
# `scripts/ci-cells.sh --binaries`, the other jobs' filters from `--skips`, the same chaos filters and the same
# gate files -- and defines nothing of its own: no second flavor list, no second shard table, no second skip
# list. What differs from ci.yml is only what coverage needs: LLVM_PROFILE_FILE, and the gates being advisory.
mode_cell() {
  local run=${1:?usage: coverage.sh --cell <a|b|c|d|excl|chaos>}
  local prof=${COV_PROF:?the job sets COV_PROF, where this category writes its .profraw set}
  local bins=${COV_BINS:-cov-bins}
  local manifest="$bins/ci-manifest.tsv"
  mkdir -p "$prof" "$ROOT/$LV_TEST_LOGS"; : > "$prof/suite-summary-${COV_TAG:?the job names its profile set with COV_TAG}.txt"
  export LLVM_PROFILE_FILE="$prof/%p-%4m.${COV_TAG}.profraw"
  export LAZYVIEW_TEST_DSNS="${LAZYVIEW_TEST_DSNS:-$(group_dsns)}"
  local -a skips=()
  read -ra skips <<< "$(scripts/ci-cells.sh --skips)"
  [ ${#skips[@]} -gt 0 ] || { echo "::error::scripts/ci-cells.sh --skips printed nothing" >&2; exit 1; }

  shard() { # <label> <log> <suite>... -- the shard's suites with the cells' --skip list
    local label=$1 log=$2; shift 2
    ci_run "$log" "$@" -- --test-threads=1 --color never "${skips[@]}"
    leg_gate "$label" "$log"
  }

  case $run in
    chaos)
      # ONE server: the flavor the faults are armed on (a chaos cell arms one upstream through the toxiproxy
      # daemon, tests/common/toxi.rs). toxi self-tests, then the scenarios, then the kill-recovery suite: the
      # same three steps, filters and gate file as the matrix's chaos cell of ci.yml.
      local s=${CHAOS_SERVER:?a chaos cell sets CHAOS_SERVER=<flavor:port>}
      export LAZYVIEW_TEST_DSNS; LAZYVIEW_TEST_DSNS=$(dsn_one "$s")
      export LAZYVIEW_TEST_TOXI=${LAZYVIEW_TEST_TOXI:-127.0.0.1:18474}
      # The chaos steps' own env, as ci.yml's chaos cell sets it: REQUIRE_MULTI=0 (a chaos cell has ONE server,
      # so a multi-target scenario must skip, and strict would call that a failure) and STRICT naming the filters
      # of THIS step, which is what makes "the chaos suite silently did not run" impossible.
      LAZYVIEW_TEST_REQUIRE_MULTI=0 LAZYVIEW_TEST_STRICT="chaos_,selftest_toxi_" \
        ci_run toxi-selftests.log chaos -- --test-threads=1 --color never selftest_toxi_
      leg_gate "$s toxi" toxi-selftests.log tests/chaos-known-red.txt
      LAZYVIEW_TEST_REQUIRE_MULTI=0 LAZYVIEW_TEST_STRICT="chaos_,selftest_toxi_" \
        ci_run chaos-scenarios.log chaos -- --test-threads=1 --color never chaos_ --skip chaos_tgt_pg_
      leg_gate "$s chaos" chaos-scenarios.log tests/chaos-known-red.txt
      LAZYVIEW_TEST_REQUIRE_MULTI=0 LAZYVIEW_TEST_STRICT="rec_" \
        ci_run chaos-recovery.log chaos_recovery -- --test-threads=1 --color never \
        --skip m1_kill_with_a_mysql_and_a_postgresql_target
      leg_gate "$s recovery" chaos-recovery.log tests/chaos-known-red.txt
      ;;
    excl)
      # tests/exclusive.rs restarts its own server's container, so it is one invocation per flavor (the
      # GLOBAL_* opt-ins are per-binary, as the step of ci.yml sets them).
      local s
      for s in $SERVERS; do
        LAZYVIEW_TEST_DSNS=$(dsn_one "$s") LAZYVIEW_TEST_GLOBAL_TZ=1 LAZYVIEW_TEST_GLOBAL_BINLOG_COMPRESS=1 \
        LAZYVIEW_TEST_GLOBAL_BINLOG_COMMIT=1 LAZYVIEW_TEST_GLOBAL_SQL_MODE=1 LAZYVIEW_TEST_PURGE_BINLOGS=1 \
          shard "exclusive $s" "exclusive-${s%%:*}.log" exclusive
      done
      ;;
    *)
      local suites; suites=$(scripts/ci-cells.sh --binaries "$run")
      # shellcheck disable=SC2086 # the shard's suites are words by design
      [ -n "$suites" ] || { echo "::error::scripts/ci-cells.sh named no suite for shard $run" >&2; exit 1; }
      # shellcheck disable=SC2086
      shard "$run" "shard-$run.log" $suites
      # Shard d owns two suites of its own (the `own` row of scripts/ci-cells.sh SHARDS): ddl once PER FLAVOR,
      # because its filter has to name the exact flavors that cannot serve the test and one group-wide
      # invocation cannot say that, and indexes against the group's DSNs. Run neither and those two binaries
      # never run anywhere in this workflow, and src/ddl.rs would read 0 %.
      if [ "$run" = d ]; then
        local s
        for s in $SERVERS; do
          LAZYVIEW_TEST_DSNS=$(dsn_one "$s") shard "ddl $s" "ddl-${s%%:*}.log" ddl
        done
        LAZYVIEW_TEST_STRICT=idx_ shard "indexes" indexes.log indexes
      fi
      # The groups with no shard E loop the exclusive suite inside shard d (the matrix's `exclusive` flag).
      if [ "${EXCLUSIVE:-0}" = 1 ]; then
        local s
        for s in $SERVERS; do
          LAZYVIEW_TEST_DSNS=$(dsn_one "$s") LAZYVIEW_TEST_GLOBAL_TZ=1 LAZYVIEW_TEST_GLOBAL_BINLOG_COMPRESS=1 \
          LAZYVIEW_TEST_GLOBAL_BINLOG_COMMIT=1 LAZYVIEW_TEST_GLOBAL_SQL_MODE=1 LAZYVIEW_TEST_PURGE_BINLOGS=1 \
            shard "exclusive $s" "exclusive-${s%%:*}.log" exclusive
        done
      fi
      ;;
  esac
  collect_engine_profraw "$prof"
  count_prof "$prof"
}

# ---- CI: the unit category (the lib + bin unit tests, once, no server) --------------------------------------
mode_unit() {
  local prof=${COV_PROF:?the job sets COV_PROF}
  local bins=${COV_BINS:-cov-bins}
  local manifest="$bins/ci-manifest.tsv"
  mkdir -p "$prof" "$ROOT/$LV_TEST_LOGS"; : > "$prof/suite-summary-${COV_TAG:?the job names its profile set with COV_TAG}.txt"
  export LLVM_PROFILE_FILE="$prof/%p-%4m.${COV_TAG}.profraw"
  # `scale_check::core_scale` is skipped here for the reason ci.yml's `unit tests` step gives: it is the
  # nightly's release benchmark of the dedup core (.github/workflows/nightly.yml, job `scale`), and one
  # debug run of the sweep is 13 minutes of this job -- 823 s of an 841 s lib run, measured 2026-12-14.
  # It adds nothing to the number either: its LEGS row in scripts/ci-cells.sh is `none`, and rule 6b of
  # this file's map self-test refuses a lib run of this script that forgets the skip.
  ci_run unit.log lib lazyview -- --test-threads=1 --color never \
    --skip burst_multi_chunk_scale --skip plan_renderings_formulations --skip scale_check::core_scale
  # The two tests the `unit tests` job keeps out of that step and runs by name (C4: a filtered or ignored test
  # must run for real somewhere). Both execute production code, so they belong in the unit number.
  ci_run unit-burst.log lib -- --test-threads=1 --color never --include-ignored \
    --exact dedup::acceptance::burst_multi_chunk_scale
  ci_run unit-plans.log lib -- --test-threads=1 --color never --include-ignored \
    --exact analyzer::tests::catalog_formulations::plan_renderings_formulations
  collect_engine_profraw "$prof"
  count_prof "$prof"
}

# ---- CI: the single-job legs (the PostgreSQL grid, the multi-server job) ------------------------------------
# Same shape as a cell: the job names SERVICES (the strings ci.yml uses), the ports come from docker-compose.test.yml,
# and every suite runs through scripts/ci-run-binaries.sh.
mode_legs() {
  local kind=${1:?usage: coverage.sh --legs <pg-target|pg-multi|pg-source|multi>}
  local prof=${COV_PROF:?the job sets COV_PROF}
  local bins=${COV_BINS:-cov-bins}
  local manifest="$bins/ci-manifest.tsv"
  mkdir -p "$prof" "$ROOT/$LV_TEST_LOGS"; : > "$prof/suite-summary-${COV_TAG:?the job names its profile set with COV_TAG}.txt"
  export LLVM_PROFILE_FILE="$prof/%p-%4m.${COV_TAG}.profraw"
  # The source side of the DSNs comes from the job's SERVERS string unless the leg names them itself (pg-multi's
  # per-source loop does). Without it the multi-server leg would run with no server at all, every test there
  # would skip, and the leg would be green and empty.
  export LAZYVIEW_TEST_DSNS="${LAZYVIEW_TEST_DSNS:-$(group_dsns)}"
  local major port src
  case $kind in
    pg-tls)
      # The #521 leg of ci.yml's integration-pg job: the two verify-full lib tests against pg17-tls. They are
      # `src/target/postgres/connect.rs` unit tests that reach a real server over TLS, so their profiles come
      # from the `lib` binary and the job puts them in the UNIT category's set. Both are required by name: a
      # SKIP is never green (the same belt ci.yml wears, in the same order: strict first, this only catches a
      # lost switch).
      ci_run pg-target-tls.log lib -- --color never --test-threads=1 --exact --nocapture \
        target::postgres::connect::tests::verify_full_connects_to_a_tls_server \
        target::postgres::connect::tests::verify_full_refuses_a_wrong_host_name
      local log; log=$(log_path pg-target-tls.log); local t
      for t in verify_full_connects_to_a_tls_server verify_full_refuses_a_wrong_host_name; do
        grep -qF "SKIP $t:" "$log" \
          && { echo "$t reported SKIP: LAZYVIEW_TEST_REQUIRE_PG_TLS=1 must fail, not skip (see $log)" >&2; exit 1; }
        grep -q "^test target::postgres::connect::tests::$t \.\.\. ok$" "$log" \
          || { echo "$t did not run and pass (see $log)" >&2; exit 1; }
      done
      ;;
    pg-target)
      # integration-pg: the PostgreSQL TARGET matrix on the baseline source mysql84, one major per leg (the
      # five targets_pg_ gates), then the #521 TLS leg, the chaos scenarios against pg17 through the daemon,
      # the two-family kill, and the index suite.
      for major in ${PG_TARGETS:-pg17 pg18 pg19}; do
        port=$(port_of "$major")
        LAZYVIEW_TEST_PG_DSNS="$major=postgres://lv:lv@127.0.0.1:$port/lvtest" \
        LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=targets_pg_ \
          ci_run "pg-target-$major.log" targets -- --test-threads=1 --color never targets_pg_
      done
      # The #521 verify-full TLS leg is NOT here: those two tests are `lib` tests, so their counts belong to the
      # unit category, and the job runs them as `--legs pg-tls` with COV_PROF pointed at the unit set. Running
      # them here too would have put the same lib run into the integration number.
      export LAZYVIEW_TEST_PG_DSNS="pg17=postgres://lv:lv@127.0.0.1:$(port_of pg17)/lvtest"
      export LAZYVIEW_TEST_TOXI=127.0.0.1:18474
      ci_run chaos-tgt-pg.log chaos -- --test-threads=1 --color never chaos_tgt_pg_
      leg_gate "postgres target chaos" chaos-tgt-pg.log tests/chaos-known-red.txt
      ci_run rec-tgt-pg.log chaos_recovery -- --test-threads=1 --color never \
        --exact m1_kill_with_a_mysql_and_a_postgresql_target
      leg_gate "postgres target recovery" rec-tgt-pg.log tests/chaos-known-red.txt
      LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=idx_ \
        ci_run pg-target-indexes.log indexes -- --test-threads=1 --color never idx_
      ;;
    pg-multi)
      # integration-pg-multi: the target pinned at pg17, the SOURCE rotated over the MySQL family -- what
      # differs per leg is the type map into PostgreSQL and the snapshot position that flavor's fence gives.
      for src in ${PG_SOURCES:-mysql80 mysql84 mysql97 percona84 percona97 mariadb106 mariadb1011 mariadb114 mariadb118 mariadb123 mariadb131}; do
        # The source's own host port, read from docker-compose.test.yml like every other port here: a DSN with a
        # made-up port would fail the leg's every test and read as a leg that ran and covered nothing.
        LAZYVIEW_TEST_DSNS=$(dsn_one "$src:$(port_of "$src")") \
        LAZYVIEW_TEST_PG_DSNS="pg17=postgres://lv:lv@127.0.0.1:$(port_of pg17)/lvtest" \
        LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=targets_pg_ \
          ci_run "pg-multi-$src.log" targets -- --test-threads=1 --color never targets_pg_
      done
      ;;
    pg-source)
      # integration-pgsrc: PostgreSQL as a SOURCE on the three majors the owner's floor keeps. The WHOLE binary
      # per major rather than one --exact filter per leg: coverage wants every test of these suites, they are all
      # pgsrc_ legs of this job in scripts/ci-cells.sh LEGS (the cells skip them), and REQUIRE_PG=1 with
      # STRICT=pgsrc_ turns a SKIP into a FAILED test, so nothing here can quietly not run.
      for major in ${PG_SOURCES:-pg17 pg18 pg19}; do
        port=$(port_of "$major")
        LAZYVIEW_TEST_PG_DSNS="$major=postgres://lv:lv@127.0.0.1:$port/lvtest" \
        LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=pgsrc_ \
          ci_run "pgsrc-replication-$major.log" pgsrc_replication -- --test-threads=1 --color never
        LAZYVIEW_TEST_PG_DSNS="$major=postgres://lv:lv@127.0.0.1:$port/lvtest" \
        LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=pgsrc_ \
          ci_run "pgsrc-transport-$major.log" pgsrc_transport -- --test-threads=1 --color never
        LAZYVIEW_TEST_PG_DSNS="$major=postgres://lv:lv@127.0.0.1:$port/lvtest" \
        LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=pgsrc_ \
          ci_run "pgsrc-slot-$major.log" pgsrc_slot -- --test-threads=1 --color never
        LAZYVIEW_TEST_PG_DSNS="$major=postgres://lv:lv@127.0.0.1:$port/lvtest" \
        LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=pgsrc_ \
          ci_run "pgsrc-cursor-$major.log" pgsrc_cursor -- --test-threads=1 --color never
      done
      # The source's own lib legs (the parse profile, pg_catalog, the floor, the slot rules, the
      # H1 cursor grammar, the walsender loop)
      # are version-independent: run once, on pg17, the floor's own major.
      LAZYVIEW_TEST_PG_DSNS="pg17=postgres://lv:lv@127.0.0.1:$(port_of pg17)/lvtest" \
      LAZYVIEW_TEST_REQUIRE_PG=1 \
        ci_run pgsrc-lib.log lib -- --color never \
          dialect::postgres::tests:: pgsrc::tests:: pgsrc::walsender::tests:: pgsrc::slot::tests:: \
          source::postgres::cursor::tests:: \
          pgsrc::transport::tests::
      # S2a-tls: the walsender over a verified TLS session on pg17-tls, the grid's only ssl=on source.
      LAZYVIEW_TEST_PG_TLS_DSN="postgres://lv:lv@localhost:$(port_of pg17-tls)/lvtest" \
      LAZYVIEW_TEST_PG_TLS_CA="$ROOT/tmp/ci-pg-tls/ca.crt" \
      LAZYVIEW_TEST_PG_DSNS="pg17=postgres://lv:lv@127.0.0.1:$(port_of pg17)/lvtest" \
      LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_REQUIRE_PG_TLS=1 LAZYVIEW_TEST_STRICT=pgsrc_ \
        ci_run pgsrc-tls.log pgsrc_transport -- --color never --exact pgsrc_transport_streams_over_tls_verified
      ;;
    multi)
      # integration-multi: three servers of three products at once (the cross-product scenario: the target that
      # is down must not hold the others).
      LAZYVIEW_TEST_REQUIRE_MULTI=1 LAZYVIEW_TEST_STRICT=targets_ \
        ci_run multi-targets.log targets -- --test-threads=1 --color never targets_ --skip targets_pg_
      LAZYVIEW_TEST_REQUIRE_MULTI=1 \
        ci_run multi-regressions.log regressions -- --test-threads=1 --color never reg_multi_target_with_one_down
      ;;
    *) echo "::error::--legs: unknown kind '$kind' (pg-target, pg-multi, pg-source, multi)" >&2; exit 2;;
  esac
  collect_engine_profraw "$prof"
  count_prof "$prof"
}

# ---- CI: merge + report, one category ----------------------------------------------------------------------
cov_is_chaos_profile() { # <path> -> 0 iff the profile belongs to a chaos cell (a cov-integration-*-CHAOS-* artifact dir)
  # Chaos cells arm one flavor through the toxiproxy daemon and KILL it on purpose (tests/common/toxi.rs), so an
  # instrumented process there can die mid-write and leave a half-written .profraw. That is the ONLY place a corrupt
  # profile is forgiven; everywhere else it is a real signal. The cell is its own per-artifact directory, so the
  # path carries the marker: prof/integration/cov-integration-<group>-CHAOS-<server>/....profraw. The marker must
  # sit in the SAME path segment as the cov-integration- prefix (a [[ == ]] * would cross '/', forgiving a CHAOS-
  # named subdir under a deterministic cell), hence the regex with [^/]* keeping it inside one segment.
  [[ $1 =~ /cov-integration-[^/]*CHAOS[^/]*/ ]]
}

# Every .profraw the merge tool NAMED as unreadable on its stderr, whatever the reason. Match the warning LINE SHAPE,
# not a whitelist of LLVM's sentences: each per-file read failure is prefixed "warning: <path>: <reason>" and <reason>
# is free text LLVM rewords between versions. The chaos kill (a process SIGKILLed mid-write, tests/common/toxi.rs) is
# measured to produce, among others, "truncated profile data", "invalid instrumentation profile data (file header is
# corrupt)" and "unrecognized instrumentation profile encoding format"; whitelisting any subset lets the others vanish
# unaccounted (and would miss a leading-capital reword). Requiring the subject to end in .profraw keeps a warning about
# anything else out. This is the one definition merge_prof and the self-test share, so it cannot drift from what ships.
cov_corrupt_from_err() { # <errfile> -> each .profraw path llvm-profdata named unreadable, one per line
  [ -s "$1" ] && sed -nE 's/^warning: (.*\.profraw): .*/\1/p' "$1"
}

# The complete set of profiles the merge did NOT fold in: those the tool named on stderr, PLUS 0-byte files, which
# llvm-profdata skips SILENTLY (a process killed before it flushed anything writes nothing). Neither may vanish
# uncounted, or "merged N valid" over-reports and "excluded K corrupt" under-reports.
cov_corrupt_paths() { # <errfile> <profraw dir>... -> sorted unique .profraw the merge skipped
  local err=$1; shift
  { cov_corrupt_from_err "$err"; [ $# -gt 0 ] && find "$@" -name '*.profraw' -type f -size 0 2>/dev/null; } | sed '/^$/d' | sort -u
}

merge_prof() { # <out.profdata> <profraw dir>...
  local out=$1; shift
  local TOOLS list n
  [ $# -gt 0 ] || { echo "::error::merge_prof: no .profraw directory given" >&2; return 2; }
  list=$(mktemp); find "$@" -name '*.profraw' -type f | sort > "$list"
  n=$(wc -l < "$list")
  [ "$n" -gt 0 ] || { echo "::error::no .profraw under $*" >&2; rm -f "$list"; return 1; }
  TOOLS=$(tools_dir)
  # A chaos cell KILLS its server by design, so an instrumented process can die mid-write and leave a .profraw with a
  # corrupt or truncated header. ONE such file must not abort the whole category: llvm-profdata's default failure-mode
  # does exactly that -- run 48954402214 lost the nightly to a single corrupt mariadb-CHAOS profile ("error: no profile
  # can be merged"). --failure-mode=all skips the unreadable files and NAMES each on stderr (a bad header is not what
  # -sparse tolerates -- -sparse is only the output format), so every skip is judged against policy below. @file keeps
  # the command line small; if the tool ever refuses the response file outright, merge in tolerant batches and merge those.
  if ! "$TOOLS/llvm-profdata" merge --failure-mode=all -sparse "@$list" -o "$out" 2> "$out.err"; then
    if grep -q 'no profile can be merged' "$out.err"; then
      # The tool itself refused: every input was unreadable (junk-shaped files produce this; a real truncated profraw
      # instead exits 0 with an empty container). That is the zero-valid case, not a response-file problem -- batching
      # a set with nothing valid in it just re-runs the same refusal and hides which files. Fall through to the
      # accounting below, which names what it can and refuses to publish a 0 % number.
      :
    else
      echo "llvm-profdata refused @$list ($n files); merging in batches of 400"
      local f part=0 parts=()
      split -l 400 "$list" "$out.batch."
      for f in "$out.batch."*; do
        part=$((part + 1))
        "$TOOLS/llvm-profdata" merge --failure-mode=all -sparse "@$f" -o "$out.p$part" 2>> "$out.err" \
          || { echo "::error::llvm-profdata failed on batch $part" >&2; return 1; }
        parts+=("$out.p$part")
      done
      "$TOOLS/llvm-profdata" merge --failure-mode=all -sparse "${parts[@]}" -o "$out" 2>> "$out.err" \
        || { echo "::error::llvm-profdata failed merging the batches" >&2; return 1; }
      rm -f "$out.batch."* "$out.p"*
    fi
  fi
  rm -f "$list"

  # The profiles the merge skipped: named on stderr (any reason) plus the 0-byte ones it drops silently. One shared
  # function feeds both the merge and the self-test, so the "excluded K" count cannot rot when LLVM rewords a message.
  local dropped=() p
  mapfile -t dropped < <(cov_corrupt_paths "$out.err" "$@")

  # Never silent, never outside a chaos cell: a corrupt profile under cov-integration-*-CHAOS-* is dropped but named
  # (path, size, cell); a corrupt profile anywhere else is the run's own red. All-corrupt is not a green either.
  local bad=() chaos=() cell
  for p in "${dropped[@]}"; do
    if cov_is_chaos_profile "$p"; then chaos+=("$p"); else bad+=("$p"); fi
  done
  if [ ${#bad[@]} -gt 0 ]; then
    for p in "${bad[@]}"; do
      echo "::error::corrupt .profraw outside a chaos cell: $p ($(wc -c < "$p" 2>/dev/null || echo '?') B) -- a profile may be dropped only under a cov-integration-*-CHAOS-* cell" >&2
    done
    echo "::error::${#bad[@]} unreadable .profraw file(s) are not in a chaos cell: the run wrote bad profiles where it should not have" >&2
    return 1
  fi
  for p in "${chaos[@]}"; do
    cell=$(basename "$(dirname "$p")")
    echo "::warning title=coverage corrupt profile::excluded $p ($(wc -c < "$p" 2>/dev/null || echo '?') B, cell $cell): invalid instrumentation profile (a chaos cell kills its server by design)"
  done

  local valid=$(( n - ${#dropped[@]} ))
  if [ "$valid" -le 0 ] || [ ! -s "$out" ]; then
    echo "::error::no valid .profraw survived in $* ($n seen, ${#dropped[@]} unreadable): refusing to report a 0 % coverage number" >&2
    return 1
  fi
  [ ${#chaos[@]} -eq 0 ] || echo "merge_prof: excluded ${#chaos[@]} corrupt .profraw under chaos cells (named above)"
  if [ "${#chaos[@]}" -gt 0 ]; then
    echo "merged $valid valid .profraw file(s) from $* (of $n seen, ${#chaos[@]} corrupt excluded under chaos cells) -> $out"
  else
    echo "merged $valid .profraw file(s) from $* -> $out"
  fi
}

cov_objects() { # <category> <binsdir> -> the --object paths of that category, one per line
  local cat=$1 bins=$2 name p
  local m="$bins/ci-manifest.tsv"
  [ -s "$m" ] || { echo "::error::$m missing: unpack the cov-bins artifact first" >&2; return 1; }
  case $cat in integration|unit|combined) ;; *) echo "::error::unknown category '$cat' (integration, unit, combined)" >&2; return 1;; esac
  while IFS=$'\t' read -r name p; do
    [ -n "$name" ] || continue
    if [ "$cat" = integration ] && { [ "$name" = lib ] || [ "$name" = lazyview ]; }; then continue; fi
    if [ "$cat" = unit ] && { [ "$name" != lib ] && [ "$name" != lazyview ]; }; then continue; fi
    [ -f "$p" ] || { echo "::error::the manifest names $p, which is not on disk" >&2; return 1; }
    printf '%s\n' "$p"
  done < "$m"
  # The engine binary is the integration side's: it is the production binary the harness spawns.
  case $cat in integration|combined) [ -f "$bins/lazyview" ] && printf '%s\n' "$bins/lazyview";; esac
  return 0
}

mode_report() { # <category> <binsdir> <outdir> <suite-summary> <profdir>...
  local cat=$1 bins=$2 out=$3 suites=$4; shift 4
  [ $# -gt 0 ] || { echo "::error::category $cat: no .profraw directory to merge" >&2; usage; }
  local TOOLS objs=() o
  case $cat in integration|unit|combined) ;; *) usage;; esac
  # The binaries and the tree must describe the same commit (see mode_build's SOURCE_SHA): the denominator comes
  # from the binary, the test-only decisions from the tree. A mismatch is not fatal -- the local one-shot has been
  # reporting for months without it, and a nightly that found its own build tree rewritten should still publish a
  # number -- but it is said out loud, in the one place a reader would otherwise trust both halves blindly.
  local built now
  built=$(cat "$bins/SOURCE_SHA" 2>/dev/null || true)
  now=$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || true)
  if [ -n "$built" ] && [ -n "$now" ] && [ "$built" != "$now" ]; then
    echo "::warning title=coverage source mismatch::category $cat: these binaries were built at ${built:0:12}, this tree is ${now:0:12}. The percentages count lines of one commit and decide test-only files from another; rebuild (scripts/coverage.sh --build), or report from a checkout of ${built:0:12}."
    [ "${COV_ALLOW_SHA_MISMATCH:-0}" = 1 ] \
      || { echo "::error::refusing to report a coverage number across two commits (COV_ALLOW_SHA_MISMATCH=1 to say you mean it)" >&2; return 1; }
  fi
  mkdir -p "$out"
  merge_prof "$out/cov.profdata" "$@"
  TOOLS=$(tools_dir)
  while read -r o; do objs+=(--object "$o"); done < <(cov_objects "$cat" "$bins")
  [ ${#objs[@]} -gt 0 ] || { echo "::error::category $cat: no object to report on" >&2; return 1; }
  "$TOOLS/llvm-cov" export -format=lcov -instr-profile "$out/cov.profdata" "${objs[@]}" \
    -ignore-filename-regex="$IGN" > "$out/cov.lcov"
  "$TOOLS/llvm-cov" show -format=html -output-dir "$out/html" -instr-profile "$out/cov.profdata" "${objs[@]}" \
    -ignore-filename-regex="$IGN" > /dev/null 2>&1
  python3 scripts/coverage-summary.py --category "$cat" --json "$out/summary-$cat.json" \
    "$out/cov.lcov" "$ROOT" "$(git rev-parse HEAD 2>/dev/null || echo unknown)" "$cat" "$suites" \
    > "$out/report-$cat.md"
  grep -m1 -i 'production line coverage' "$out/report-$cat.md"
}

# ---- CI: the nightly's three numbers -----------------------------------------------------------------------
mode_summary() { # <dir with summary-<category>.json> [previous night's dir]
  local out=$1 prev=${2:-}
  python3 - "$out" "$prev" "${COV_WARN_BELOW:-90}" <<'PY'
import json, os, sys

out, prev, bar = sys.argv[1], sys.argv[2], float(sys.argv[3])
LABEL = {"integration": "integration-only production line coverage",
         "unit": "unit-only production line coverage",
         "combined": "combined production line coverage"}
ORDER = ["integration", "unit", "combined"]

def load(d, cat):
    if not d:
        return None
    p = os.path.join(d, "summary-%s.json" % cat)
    try:
        with open(p, encoding="utf-8") as fh:
            j = json.load(fh)
    except (OSError, ValueError):
        return None
    return j if j.get("lines") else None

now, before, missing = {}, {}, []
for cat in ORDER:
    j = load(out, cat)
    if j is None:
        missing.append(cat)
    else:
        now[cat] = j
        p = load(prev, cat)
        if p:
            before[cat] = p

if not now:
    print("::error::no category produced a summary: the instrumented build or every run job failed")
    sys.exit(1)

sha = next(iter(now.values()))["sha"]
print("# nightly coverage at %s" % sha[:7])
print()
# The headline FIRST (owner 2026-12-06): integration-only, the number no lib/unit test is in.
for cat in ORDER:
    j = now.get(cat)
    if j is None:
        print("- **%s: NOT MEASURED** (no .profraw of this category reached the report)" % LABEL[cat])
        continue
    line = "%s: **%.1f %%** (%d/%d) at %s" % (LABEL[cat], j["percent"], j["covered"], j["lines"], sha[:7])
    if cat in ("integration", "unit"):
        # The owner bar of 2026-11-05 was measured on the COMBINED figure, so the halves get no bar of their
        # own; what they get is their night-to-night movement, when the previous artifact is still there.
        if cat in before:
            line += " (delta %+0.1f pt against the previous night's %.1f %%)" % (
                j["percent"] - before[cat]["percent"], before[cat]["percent"])
        else:
            line += " (no previous-night artifact to compare with)"
    print("- " + line)
print()
if "combined" in now:
    c = now["combined"]
    if c["percent"] < bar:
        # A warning, never a failure: this workflow gates nothing (it is not in the required set and no
        # branch protection reads it), and a red nightly nobody owns is how an advisory job dies.
        print("::warning title=coverage below the owner bar::combined production line coverage is %.1f %%, "
              "below the %.0f %% bar of 2026-11-05 (%d/%d lines). Advisory job: nothing gates on it."
              % (c["percent"], bar, c["covered"], c["lines"]))
        print("> combined is **%.1f %%**, below the owner's %.0f %% bar." % (c["percent"], bar))
    else:
        print("> combined is %.1f %%, at or above the owner's %.0f %% bar." % (c["percent"], bar))
if missing:
    print(">\n> categories with no measurement this night: %s" % ", ".join(missing))

suites = os.path.join(out, "suite-summary.txt")
if os.path.exists(suites):
    rows = [l.rstrip("\n") for l in open(suites, encoding="utf-8", errors="replace") if l.strip()]
    if rows:
        print("\n## Suites that ran (from the cells' own summary lines)\n")
        print("```\n" + "\n".join(sorted(rows)) + "\n```")
        red = [r for r in rows if not r.split("\t")[1].startswith("rc=0")]
        if red:
            print("\n> %d of %d suite runs did not exit 0 (advisory: the lines they executed are still counted)."
                  % (len(red), len(rows)))

# Per-file table, ascending, of the HEADLINE category. The other two are in the artifact's own
# report-<category>.md; one table keeps the summary readable and is the one a reviewer wants.
head = now.get("integration") or now["combined"]
rows = [(f, v["lines"], v["covered"]) for f, v in head["files"].items() if v["lines"]]
print("\n## %s, per file (ascending)\n" % LABEL["integration"])
print("| file | lines | covered | % |")
print("|---|---:|---:|---:|")
for f, l, c in sorted(rows, key=lambda r: r[2] / r[1]):
    print("| %s | %d | %d | %.1f |" % (f, l, c, 100.0 * c / l))
PY
}

# ---- the self-test -----------------------------------------------------------------------------------------
# The two halves of the nightly report that can be wrong without a single test noticing: which binaries a category
# counts (a swapped category would publish the unit number as the integration one and nobody would see it) and what
# the summary says at and below the owner's bar. Fixtures only: no cargo, no llvm, no server.
mode_self_test() {
  local t rc=0
  t=$(mktemp -d); trap 'rm -rf "$t"' RETURN
  err() { echo "::error title=coverage self-test::$*" >&2; rc=1; }

  # 1. a build-tests-shaped manifest: the two unit-side names, three suites, and the engine binary.
  mkdir -p "$t/bins/deps" "$t/prof" "$t/out" "$t/prev"
  printf 'lib\t%s/bins/deps/lib-1\nlazyview\t%s/bins/deps/lazyview-2\nhealth\t%s/bins/deps/health-3\ntargets\t%s/bins/deps/targets-4\nchaos\t%s/bins/deps/chaos-5\n' \
    "$t" "$t" "$t" "$t" "$t" > "$t/bins/ci-manifest.tsv"
  : > "$t/bins/deps/lib-1"; : > "$t/bins/deps/lazyview-2"; : > "$t/bins/deps/health-3"
  : > "$t/bins/deps/targets-4"; : > "$t/bins/deps/chaos-5"; : > "$t/bins/lazyview"
  local got
  got=$(cov_objects integration "$t/bins" | sed "s|$t/||" | paste -sd, -)
  [ "$got" = "bins/deps/health-3,bins/deps/targets-4,bins/deps/chaos-5,bins/lazyview" ] \
    || err "the integration category counts '$got': it must be the suites plus the engine, never the lib or bin unit tests"
  got=$(cov_objects unit "$t/bins" | sed "s|$t/||" | paste -sd, -)
  [ "$got" = "bins/deps/lib-1,bins/deps/lazyview-2" ] \
    || err "the unit category counts '$got': it must be the lib and bin unit test binaries only"
  got=$(cov_objects combined "$t/bins" | sed "s|$t/||" | paste -sd, -)
  [ "$got" = "bins/deps/lib-1,bins/deps/lazyview-2,bins/deps/health-3,bins/deps/targets-4,bins/deps/chaos-5,bins/lazyview" ] \
    || err "the combined category counts '$got': it must be every object of both sides"
  cov_objects bogus "$t/bins" >/dev/null 2>&1 && err "cov_objects accepted an unknown category"

  # 2. an empty .profraw set is an error, never a silent 0 %.
  merge_prof "$t/out/cov.profdata" "$t/prof" >/dev/null 2>&1 && err "merge_prof accepted a directory with no .profraw in it"

  # 2b. which corrupt .profraw may be dropped: ONLY a chaos cell's. Paths are the exact per-artifact layout the
  #     report job builds (prof/<category>/<artifact>/<file>), so this pins the classifier against real CI shapes.
  cov_is_chaos_profile "$t/prof/integration/cov-integration-mariadb-CHAOS-mariadb1011/gw0-42-0.profraw" \
    || err "a chaos cell's .profraw was not recognised: real corruption there would be reported as a red, not skipped"
  cov_is_chaos_profile "$t/prof/integration/cov-integration-CHAOS/pg19-x.profraw" \
    || err "a CHAOS-only cell directory was not recognised as chaos"
  cov_is_chaos_profile "$t/prof/integration/cov-integration-mysql-A/gw0-42-0.profraw" \
    && err "a non-chaos integration .profraw was treated as chaos: corruption in a deterministic cell must stay red"
  cov_is_chaos_profile "$t/prof/unit/cov-unit-pg-tls/x.profraw" \
    && err "a unit .profraw was treated as chaos: corruption there must stay red"
  cov_is_chaos_profile "$t/prof/integration/cov-integration-mysql-A/CHAOS-in-a-subdir/x.profraw" \
    && err "a CHAOS-named subdir under a non-chaos cell was forgiven: only a cov-integration-*-CHAOS-* cell may drop one"

  # 2c. the skip-detector must read EVERY file the merge tool named, by warning LINE SHAPE, not a whitelist of LLVM's
  #     sentences. The three lines below are the verbatim wording llvm-profdata (the pinned toolchain) produces: the
  #     exact line the real 11 MB mariadb-CHAOS profile printed in run 48954402214, the "truncated profile data" a
  #     mid-write chaos kill leaves (a 1-byte / half-written file), and "unrecognized ... encoding format" a junk
  #     file gives. This uses the SAME cov_corrupt_* functions merge_prof calls, and needs no llvm.
  local cerr="$t/merge.err" rec
  printf '%s\n' \
    'warning: /run/prof/integration/cov-integration-mariadb-CHAOS-mariadb1011/engine-4961.profraw: invalid instrumentation profile data (file header is corrupt)' \
    'warning: /run/prof/integration/cov-integration-mysql-CHAOS-mysql84/engine-killed.profraw: truncated profile data' \
    'warning: /run/prof/integration/cov-integration-postgres-pg18/engine-rand.profraw: unrecognized instrumentation profile encoding format' \
    > "$cerr"
  rec=$(cov_corrupt_from_err "$cerr")
  grep -q 'mariadb-CHAOS-mariadb1011/engine-4961.profraw$' <<<"$rec" \
    || err "the corrupt profile the real mariadb-CHAOS artifact produced was not named"
  grep -q 'mysql-CHAOS-mysql84/engine-killed.profraw$' <<<"$rec" \
    || err "'truncated profile data' (the ordinary mid-write chaos kill) escaped the detector -- the reason-whitelist defect"
  grep -q 'postgres-pg18/engine-rand.profraw$' <<<"$rec" \
    || err "'unrecognized instrumentation profile encoding format' was not counted"
  # fail-before, self-documenting: the reason-whitelist a reviewer flagged recovers only 2 of these 3 -- it loses the
  # truncated line, exactly the shape the chaos cells produce. If LLVM ever rewords so this "matches", the assumption
  # changed and this line is the canary.
  grep -q 'engine-killed.profraw' <(grep -E 'invalid instrumentation profile data|unrecognized instrumentation profile encoding format' "$cerr" | sed -nE 's/^warning: (.*\.profraw): .*/\1/p') \
    && err "the whitelist unexpectedly recovered 'truncated profile data' -- LLVM wording changed, revisit the detector"
  # the 0-byte half: llvm-profdata skips an empty profile SILENTLY (no warning line), so only find -size 0 accounts
  # for it. cov_corrupt_paths must combine both halves: 3 named above + this empty one = 4 skipped, none lost.
  local zdir="$t/zero-cell"; mkdir -p "$zdir/cov-integration-mysql-A"; : > "$zdir/cov-integration-mysql-A/empty.profraw"
  rec=$(cov_corrupt_paths "$cerr" "$zdir")
  [ "$(grep -c '\.profraw$' <<<"$rec")" = 4 ] \
    || err "cov_corrupt_paths recovered $(grep -c '\.profraw$' <<<"$rec") of 4 skipped profiles (3 named + 1 zero-byte)"

  # 3. the summary: the three numbers, their deltas, the warning at the bar, the missing halves.
  mksum() { # <dir> <category> <percent> <covered> <lines> <sha>
    python3 - "$1" "$2" "$3" "$4" "$5" "$6" <<'PY'
import json, os, sys
d, cat, pct, c, l, sha = sys.argv[1:7]
c, l = int(c), int(l)
json.dump({"sha": sha, "percent": float(pct), "covered": c, "lines": l,
           "files": {"src/engine.rs": {"lines": l, "covered": c}, "src/rare.rs": {"lines": 10, "covered": 1}}},
          open(os.path.join(d, "summary-%s.json" % cat), "w"))
PY
  }
  mksum "$t/out" integration 88.0 17600 20000 deadbee000000000000000000000000000000000
  mksum "$t/out" unit 70.0 14000 20000 deadbee000000000000000000000000000000000
  mksum "$t/out" combined 91.0 18200 20000 deadbee000000000000000000000000000000000
  mksum "$t/prev" integration 87.5 17500 20000 cafe12300000000000000000000000000000000
  mksum "$t/prev" unit 69.0 13800 20000 cafe12300000000000000000000000000000000
  local s; s=$(mode_summary "$t/out" "$t/prev")
  grep -q 'integration-only production line coverage: \*\*88.0 %\*\* (17600/20000) at deadbee' <<<"$s" \
    || err "the headline line is wrong: $(head -4 <<<"$s" | tr '\n' '|')"
  [ "$(grep -n 'integration-only production line coverage' <<<"$s" | head -1 | cut -d: -f1)" -le 4 ] \
    || err "the integration-only number is not the first thing the summary says after the title"
  grep -q 'delta +0.5 pt against the previous night' <<<"$s" || err "the integration delta against the previous night is missing"
  grep -q 'delta +1.0 pt against the previous night' <<<"$s" || err "the unit delta against the previous night is missing"
  grep -q '^| src/rare.rs | 10 | 1 | 10.0 |$' <<<"$s" || err "the per-file table is missing or not sorted ascending"
  grep -q '::warning' <<<"$s" && err "the summary warned at 91.0 % combined: the bar is 90 and this run is above it"
  grep -q 'at or above the owner' <<<"$s" || err "the summary does not say the combined figure clears the bar"
  # below the bar: the warning names the COMBINED figure, never one of the halves
  mksum "$t/out" combined 89.9 17980 20000 deadbee000000000000000000000000000000000
  s=$(mode_summary "$t/out" "$t/prev")
  grep -q '::warning title=coverage below the owner bar::combined production line coverage is 89.9 %' <<<"$s" \
    || err "no ::warning:: for a combined figure below the bar ($(grep -c '::warning' <<<"$s") warning lines)"
  grep -q '::warning.*integration-only' <<<"$s" && err "the warning fired on a half: the 2026-11-05 bar is the combined figure's"
  # no previous artifact: say so, never invent a delta
  s=$(mode_summary "$t/out")
  grep -q 'no previous-night artifact to compare with' <<<"$s" || err "a first nightly must say there is nothing to compare with"
  # a category that produced nothing is reported as such, not published as 0 %
  rm -f "$t/out/summary-unit.json"
  s=$(mode_summary "$t/out")
  grep -q 'unit-only production line coverage: NOT MEASURED' <<<"$s" || err "a category with no profile must read as NOT MEASURED, not as 0 %"
  grep -q 'no measurement this night' <<<"$s" || err "the summary must name the categories that did not run"
  # the suite table: what ran, and how many of them did not exit 0
  printf 'health\trc=0\ttest result: ok. 12 passed; 0 failed\nchaos\trc=1\tno test result line\n' > "$t/out/suite-summary.txt"
  s=$(mode_summary "$t/out")
  grep -q 'Suites that ran' <<<"$s" || err "the summary must list the suites that ran"
  grep -q '1 of 2 suite runs did not exit 0' <<<"$s" || err "the summary must count the suite runs that went red"

  # 4. the exclusion rule itself, on a fabricated crate: `#[cfg(test)] mod tests;` pulls in a file the shipped
  #    binary never contains, and since 2026-11-05 the unit tests live in exactly such files (14 of them, 11,287
  #    instrumented lines). Counting them would print a production number made of test code -- the one silent lie
  #    this script can tell, so it is the one the self-test has to catch.
  mkdir -p "$t/repo/src/engine"
  printf 'pub mod engine;\nfn a() { let x = 1; x }\nfn b() { let x = 2; x }\nfn never_ran() { unreachable!() }\n#[cfg(test)]\nmod tests;\n' > "$t/repo/src/lib.rs"
  printf '#[test]\nfn only_a_test_build_compiles_this() { assert!(true); }\n' > "$t/repo/src/tests.rs"
  printf 'pub fn one() { 1 }\npub fn two() { 2 }\npub fn three() { 3 }\npub fn four() { 4 }\nfn five() { 5 }\n#[cfg(test)]\nmod tests;\nmod shared;\n' > "$t/repo/src/engine/mod.rs"
  # Two more files, and they are the point of the fixture: `fixtures.rs` is named only by a `#[path] mod` INSIDE a
  # test-only file (no cfg of its own, exactly how src/analyzer/tests.rs pulls in tests_rename.rs), so it is test
  # code too; `shared.rs` is named by a production `mod`, so it is production code. One rule, opposite answers.
  printf '#[test]\nfn also_test_only() { assert!(true); }\n#[path = "fixtures.rs"]\nmod fixtures;\n' > "$t/repo/src/engine/tests.rs"
  printf '#[test]\nfn a_fixture() { assert!(true); }\n' > "$t/repo/src/engine/fixtures.rs"
  printf 'pub fn six() { 6 }\npub fn seven() { 7 }\npub fn eight() { 8 }\n' > "$t/repo/src/engine/shared.rs"
  { for spec in "src/lib.rs 4 3" "src/tests.rs 2 2" "src/engine/mod.rs 7 7" "src/engine/tests.rs 2 2" \
                "src/engine/fixtures.rs 2 2" "src/engine/shared.rs 3 2"; do
      set -- $spec
      echo "SF:$t/repo/$1"
      for i in $(seq 1 "$2"); do echo "DA:$i,$([ "$i" -le "$3" ] && echo 1 || echo 0)"; done
      echo "end_of_record"
    done; } > "$t/repo/cov.lcov"
  local rep; rep=$(python3 scripts/coverage-summary.py --category unit --json "$t/repo/summary.json" \
    "$t/repo/cov.lcov" "$t/repo" deadbee0 unit /nonexistent 2>&1)
  # 4 (lib) + 5 (engine/mod, its two cfg(test) lines gone) + 3 (engine/shared) = 12 instrumented lines, 10 of
  # them covered. The two test files and the file only they name contribute nothing.
  grep -qF 'production line coverage: 83.3 %** (10 of 12 instrumented lines' <<<"$rep" \
    || err "the exclusion rule counts test code as production: $(grep -m1 'production line coverage' <<<"$rep")"
  grep -qE '^\| src/lib\.rs \| 4 \| 3 \| 75.0 \|$' <<<"$rep" || err "src/lib.rs is not the 4-line/3-covered production file it is: $(grep 'src/lib.rs' <<<"$rep")"
  grep -qE '^\| src/engine/mod\.rs \| 5 \| 5 \| 100.0 \|$' <<<"$rep" \
    || err "the #[cfg(test)] mod tests; lines of a production file are still in its count: $(grep 'engine/mod.rs' <<<"$rep")"
  grep -qE '^\| src/engine/shared\.rs \| 3 \| 2 \| 66.7 \|$' <<<"$rep" \
    || err "src/engine/shared.rs, named by a production mod, is not in the table: $(grep 'engine/shared.rs' <<<"$rep")"
  grep -q 'src/tests.rs' <<<"$rep" && err "src/tests.rs (a cfg(test) module file) was counted as production code"
  grep -q 'src/engine/tests.rs' <<<"$rep" && err "src/engine/tests.rs (a cfg(test) module file) was counted as production code"
  grep -q 'src/engine/fixtures.rs' <<<"$rep" \
    && err "src/engine/fixtures.rs was counted as production code although only a test-only file names it"

  # 5. the profile file name, the one thing in the CI modes that can break the number without breaking anything:
  #    21 runners reuse pids and per-binary hashes, and the report job unpacks every cell's set into one directory,
  #    so the pattern must carry the job's COV_TAG or two cells overwrite each other's counters in silence.
  local n; n=$(grep -cE '^[[:space:]]*export LLVM_PROFILE_FILE="\$prof/%p-%4m\.\$\{COV_TAG\}\.profraw"$' scripts/coverage.sh)
  [ "$n" = 3 ] || err "the three CI modes (--cell, --unit, --legs) must name their .profraw files with \$COV_TAG: found $n of 3 (a set unpacked into one category directory would collide)"

  # 6. provenance: the denominator comes from the binary, the test-only decisions from the tree, so --merge-report
  #    has to refuse when the two are different commits. Silent, this is a plausible wrong number; loud, it is a
  #    rebuild. (Checked before any llvm tool is needed, so the fixture needs neither cargo nor a profraw set.)
  printf 'deadbeefdeadbeefdeadbeefdeadbeefdeadbeef\n' > "$t/bins/SOURCE_SHA"
  local mm; mm=$(bash scripts/coverage.sh --merge-report unit "$t/bins" "$t/out/mismatch" /nonexistent "$t/prof" 2>&1 || true)
  grep -q 'refusing to report a coverage number across two commits' <<<"$mm" \
    || err "--merge-report did not refuse two different commits; it said: $(head -1 <<<"$mm")"
  grep -q 'coverage source mismatch' <<<"$mm" \
    || err "--merge-report refused without saying why (the ::warning:: line names both shas)"
  rm -f "$t/bins/SOURCE_SHA"

  [ $rc = 0 ] && echo "coverage self-test: ok (3 categories from one manifest, the per-file table, the deltas, the bar, the test-only exclusion, the profile file name, the provenance guard)"
  return $rc
}

case ${1:-run} in
  run) main_local;;
  --lib-only) main_local --lib-only;;
  --build) shift; mode_build "$@";;
  --cell) shift; mode_cell "$@";;
  --unit) shift; mode_unit "$@";;
  --legs) shift; mode_legs "$@";;
  --merge-report) shift; mode_report "$@";;
  --summary) shift; mode_summary "$@";;
  --self-test) shift; mode_self_test "$@";;
  *) usage;;
esac
