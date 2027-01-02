#!/usr/bin/env bash
# The nightly report of steady-state throughput per view shape (tests/bench_throughput.rs, run by
# .github/workflows/nightly.yml's `throughput` job): turns the run's `MEASURED` lines into one table
# on the job summary — events/s and rows/s per shape and flavor, the median of the rounds with the
# min..max spread the run measured — and records what the numbers were taken ON (runner type, build
# sha, PSI/IO of the runner), because a rate without its machine is an anecdote.
#
#   usage: scripts/throughput-check.sh [options] LOG...
#
#     --summary FILE     append the markdown table to FILE (the runner's $GITHUB_STEP_SUMMARY)
#     --shapes LIST      the shapes the run must report (default: the six of
#                        tests/common/benchwork.rs `shapes()`; --self-test pins the list to that file)
#     --leg source|pg    which leg this log is: the source leg or the PostgreSQL-target leg
#     --flavor NAME      the flavor name the log's TABLE lines must carry (the LAZYVIEW_TEST_DSNS key)
#     --rounds N         the rounds per shape the job promised (LAZYVIEW_TEST_BENCH_REPS): a run with
#                        fewer measured windows than this is not the report the nightly advertises
#     --spread-warn PCT  the relative spread (max-min)/median that earns a `::warning::` (default 25)
#     --psi-warn PCT     the PSI `some avg10` of cpu or io that earns a `::warning::` (default 25)
#     --json FILE        also check the run's LAZYVIEW_TEST_BENCH_JSON artifact (present, non-empty,
#                        a window for every shape, and it names the build sha)
#     --cells FILE       also write the run's numbers as flat machine-readable lines, for the regression
#                        guard scripts/throughput-guard.sh (the layout is in the block that writes it).
#                        Written only when this script found the run publishable, so the trust gate stays
#                        here alone: the guard does not re-read the log, and a run that cannot be
#                        published is a run it cannot judge either.
#     --night NAME       the id those cells are filed under (a nightly run id; default: the build sha)
#     --title TEXT       the heading of the summary section
#     --self-test        run the fixtures of this script's own line shapes (no cargo, no servers) and
#                        pin --shapes and the four log names against tests/ (see the two blocks below)
#
# ADVISORY, and it stays that way (lv-super's brief of 2026-12-09, the same shape as #622's scale
# check): NO rate threshold exists in this script, so a slower number is never red — the table is a
# report, not a budget, and the budgets of the throughput plan (PR5) are a pull request's, not the
# nightly's. What DOES fail here, as an `::error::`, is a run that cannot be trusted:
#   * a required shape missing from the table (renamed, filtered out by LAZYVIEW_TEST_BENCH_SHAPES,
#     or its views never reached `ready`),
#   * no result line at all: no libtest `test result:` line, a run that failed or ignored the test, a
#     printed SKIP of the leg's test, or no `bench start` header for the leg,
#   * a shape whose table says it measured N rounds while the run wrote a different number of windows
#     (or none), or fewer rounds than the job promised,
#   * a median that is not a positive number (events/s or rows/s at 0 means nothing flowed),
#   * a TABLE line of another flavor or leg than the one named on the command line (the job and the
#     log disagree about what was measured),
#   * the JSON artifact missing a shape's windows, or naming no build sha, when --json is given.
# A warning, never red: a shape whose rounds disagree by over --spread-warn percent (the runner was
# noisy), and a runner whose PSI cpu or io `some avg10` is over --psi-warn.
#
# The lines it reads are the contract of tests/bench_throughput.rs and tests/common/engineproc.rs
# (`measured()`), which is what the fixtures of --self-test are made of. libtest prints a suite's own
# stderr BETWEEN `test <name> ...` and its verdict — and this suite prints a line per window there —
# so the verdict is never read off one line: the `test result:` counts are the fail-closed net (the
# lesson scripts/chaos-gate.sh learned in #393), and `test <name> ...` only proves it started.
#
# Exit codes: 0 the report is trustworthy; 1 it is not (the `::error::` reasons above); 2 usage.
set -uo pipefail

# The six shapes of the plan's §1, as tests/common/benchwork.rs `shapes()` names them. --self-test
# fails when the two lists disagree, so this one cannot drift from the suite silently.
DEFAULT_SHAPES="simple join fanout aggregate cascade setop"
SHAPES=$DEFAULT_SHAPES
# The four names of tests/bench_throughput.rs this script reads, and they are NOT interchangeable: the
# `bench start` header carries the label `run(Leg::Source, ...)` passes down to scenario()
# (`bench_throughput`), while libtest prints the `fn` name of the test (`bench_throughput_shapes`). A
# SKIP line carries that real libtest name, with the scenario label in brackets when they differ. A
# script that looks for one where the other is printed finds nothing: a source-leg nightly would publish
# no table at all while a self-test that invented its own fixture name stayed green. --self-test reads all
# four out of the suite and refuses to stay green when one of them moves here without moving there.
HDR_SOURCE=bench_throughput;          TEST_SOURCE=bench_throughput_shapes
HDR_PG=bench_throughput_pg_target;    TEST_PG=bench_throughput_pg_target
LEG=source
FLAVOR=""
ROUNDS=3
SPREAD_WARN=25
PSI_WARN=25
SUMMARY=""
JSON=""
CELLS=""
NIGHT=""
TITLE="Nightly throughput per view shape (advisory)"
logs=()

usage() {
  echo "usage: scripts/throughput-check.sh [--summary FILE] [--shapes LIST] [--leg source|pg] [--flavor NAME] [--rounds N] [--spread-warn PCT] [--psi-warn PCT] [--json FILE] [--cells FILE] [--night NAME] [--title TEXT] LOG..." >&2
  echo "       scripts/throughput-check.sh --self-test" >&2
  echo "       (the header of this script documents the rules and the exit codes)" >&2
}

selftest=0
while [ $# -gt 0 ]; do
  case $1 in
    --summary) SUMMARY=${2:-}; shift 2;;
    --shapes) SHAPES=${2:-}; shift 2;;
    --leg) LEG=${2:-}; shift 2;;
    --flavor) FLAVOR=${2:-}; shift 2;;
    --rounds) ROUNDS=${2:-}; shift 2;;
    --spread-warn) SPREAD_WARN=${2:-}; shift 2;;
    --psi-warn) PSI_WARN=${2:-}; shift 2;;
    --json) JSON=${2:-}; shift 2;;
    --cells) CELLS=${2:-}; shift 2;;
    --night) NIGHT=${2:-}; shift 2;;
    --title) TITLE=${2:-}; shift 2;;
    --self-test) selftest=1; shift;;
    -h|--help) sed -n '2,55p' "$0"; exit 0;;
    -*) echo "throughput-check: unknown argument $1" >&2; usage; exit 2;;
    *) logs+=("$1"); shift;;
  esac
done

case $LEG in
  source|Source)
    LEG=source; LEG_LABEL=Source
    TEST=$TEST_SOURCE      # the name libtest prints for the test this leg runs
    HDR_TEST=$HDR_SOURCE   # the scenario label in the `bench start` header and bracketed SKIP line
    ;;
  pg|PgTarget)
    LEG=pg; LEG_LABEL=PgTarget
    TEST=$TEST_PG
    HDR_TEST=$HDR_PG
    ;;
  *) echo "throughput-check: --leg must be source or pg (got '$LEG')" >&2; exit 2;;
esac

if [ "$selftest" != 1 ]; then
  [ ${#logs[@]} -gt 0 ] || { echo "throughput-check: no log named" >&2; usage; exit 2; }
  [ -n "$FLAVOR" ] || { echo "throughput-check: --flavor is required: the TABLE lines carry it, and without it the report cannot say which server produced these rates" >&2; exit 2; }
  case $ROUNDS in ''|*[!0-9]*) echo "throughput-check: --rounds must be a number (got '$ROUNDS')" >&2; exit 2;; esac
  [ "$ROUNDS" -ge 1 ] || { echo "throughput-check: --rounds must be at least 1" >&2; exit 2; }
  [ -n "$SHAPES" ] || { echo "throughput-check: --shapes is empty: a report that requires no shape proves nothing" >&2; exit 2; }
  for l in "${logs[@]}"; do
    [ -s "$l" ] || { echo "::error::$l is missing or empty: the run step teed no output, so there is no throughput report for this flavor" >&2; exit 1; }
  done
fi

# ---- the runner, as the numbers were taken on it -------------------------------------------------------
# Best effort by design: every read is one small file, and a kernel or a runner that does not expose
# it gets `unavailable` rather than a red run. PSI (/proc/pressure) is the honest column: it says
# whether the runner itself was stalled on cpu or io while the window ran, which is the difference
# between "the engine is slow" and "the machine was busy" (the owner's rule that a number cites its
# measurement). None of it is a verdict except as a `::warning::`.
#
# The PSI root is a variable (env `PSI_ROOT`, default /proc/pressure) rather than a literal so those
# readings can be pinned: a shared machine over --psi-warn makes its own cpu `some avg10` reach the
# report, and the starvation warning carries the same `Nightly throughput` title as the spread warning,
# so a busy host used to decide a self-test case that is about the spread bound (#694). --self-test
# points this at a fixture dir of fixed readings; a real run reads the real /proc/pressure.
first_of() { [ -r "$1" ] && head -1 "$1" 2>/dev/null | tr -s ' ' || echo unavailable; }

PSI_ROOT=${PSI_ROOT:-/proc/pressure}

psi_line() {
  local f out=""
  for f in cpu memory io; do
    [ -r "$PSI_ROOT/$f" ] || continue
    out="$out $f=$(head -1 "$PSI_ROOT/$f" 2>/dev/null | tr -s ' ' | sed 's/ *$//')"
  done
  [ -n "$out" ] && printf '%s' "${out# }" || printf 'unavailable (PSI not enabled on this kernel)'
}

runner_context() {
  local cores mem cpu virt load psi sha
  cores=$(nproc 2>/dev/null || echo unknown)
  mem=$(awk '/^MemTotal:/ {printf "%.0f GiB", $2 / 1048576}' /proc/meminfo 2>/dev/null || echo unknown)
  [ -n "$mem" ] || mem=unknown
  cpu=$(sed -n 's/^model name[[:space:]]*:[[:space:]]*//p' /proc/cpuinfo 2>/dev/null | head -1)
  [ -n "$cpu" ] || cpu=unknown
  virt=$(cat /sys/devices/virtual/dmi/id/product_name 2>/dev/null | tr -d '\n')
  [ -n "$virt" ] || virt=unknown
  load=$(first_of /proc/loadavg)
  psi=$(psi_line)
  sha=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
  printf 'runner=%s arch=%s image=%s%s vm="%s" cpu="%s" cores=%s mem=%s\n' \
    "${RUNNER_OS:-local}" "${RUNNER_ARCH:-$(uname -m)}" "${ImageOS:-unknown}" "${ImageVersion:+ ${ImageVersion}}" \
    "$virt" "$cpu" "$cores" "$mem"
  printf 'loadavg=[%s] psi=%s\n' "$load" "$psi"
  printf 'build_sha=%s (the checkout this report was produced from)\n' "$sha"
}

# ---- the report ----------------------------------------------------------------------------------------
report() {
  local ctx_line
  ctx_line=$(runner_context)
  awk -v required="$SHAPES" -v leg_label="$LEG_LABEL" -v flavor="$FLAVOR" \
      -v test_name="$TEST" -v hdr_test="$HDR_TEST" -v rounds="$ROUNDS" -v spread_warn="$SPREAD_WARN" -v psi_warn="$PSI_WARN" \
      -v title="$TITLE" -v ctx="$ctx_line" -v logs="$(printf '%s ' "${logs[@]}")" \
      -v cells_out="$CELLS" -v night_opt="$NIGHT" '
  # One key=value token lookup in a slice of the line, the way scripts/scale-check.sh reads its report.
  # A bracketed value (loadavg=[a b c]) is taken from inside the brackets, not up to the space.
  function kv(s, k,   p, rest, sp) {
    p = index(s, k "=")
    if (p == 0) return ""
    rest = substr(s, p + length(k) + 1)
    if (substr(rest, 1, 1) == "[") { sub(/\].*/, "", rest); return substr(rest, 2) }
    sp = index(rest, " ")
    return sp == 0 ? rest : substr(rest, 1, sp - 1)
  }
  # The [min..max] printed immediately after a column of the table line, as text.
  function rngtext(s, k,   p, rest, e) {
    p = index(s, k "=")
    if (p == 0) return ""
    rest = substr(s, p)
    p = index(rest, "[")
    if (p == 0) return ""
    rest = substr(rest, p + 1)
    e = index(rest, "]")
    if (e == 0) return ""
    return substr(rest, 1, e - 1)
  }
  function isnum(v) { return v ~ /^-?[0-9]+([.][0-9]+)?([eE][-+]?[0-9]+)?$/ }
  # The suite prints the medians as raw f64; the report rounds them (the digits are not the point,
  # the order of magnitude is), and keeps the raw value in the job log and the JSON artifact.
  function f0(v) { return isnum(v) ? sprintf("%.0f", v + 0) : (v == "" ? "—" : v) }
  function f1(v) { return isnum(v) ? sprintf("%.1f", v + 0) : (v == "" ? "—" : v) }
  function f2(v) { return isnum(v) ? sprintf("%.2f", v + 0) : (v == "" ? "—" : v) }
  function relspread(med, lo, hi,   d) {
    if (!isnum(med) || med + 0 <= 0 || !isnum(lo) || !isnum(hi)) return -1
    d = (hi - lo) / med * 100
    return d < 0 ? -d : d
  }
  # The first word of a key=value token of the runner line, lower-cased: `image=ubuntu24.04 20260101.1`
  # is the machine class `ubuntu24.04`, because the dated build of that image moves on a quarterly
  # refresh without moving the hardware, and the machine class is the one thing two nights must agree
  # on before their rates may be compared at all (the rule scripts/throughput-guard.sh gates on).
  function field(s, k,   v) { v = kv(s, k); sub(/ .*/, "", v); return tolower(v) }
  # One meta line of the --cells file (see the block that writes them).
  function m(k, v) { printf "M\t%s\t%s\t%s\n", night, k, v > cells_out }
  {
    line = $0

    # 1. The run header: the comparability controls of the plan (seed, budget, rounds, writers,
    #    pinning, governor) plus the engine binary and the sha the rates belong to. The `test=` it carries
    #    is the scenario name tests/bench_throughput.rs passes to run() — `bench_throughput` for this leg —
    #    which is NOT the name libtest prints for it (`bench_throughput_shapes`): two different things, and
    #    --self-test pins both against the source of the suite so neither can drift into a nightly that
    #    finds no header (see HDR_SOURCE at the top of this file).
    if (index(line, "bench start test=")) {
      s = substr(line, index(line, "bench start test="))
      if (kv(s, "leg") == leg_label && kv(s, "test") == hdr_test) {
        hdr = 1
        h_seed = kv(s, "seed"); h_rows = kv(s, "rows"); h_reps = kv(s, "reps")
        h_writers = kv(s, "writers"); h_minw = kv(s, "min_window_s"); h_pin = kv(s, "pin")
        h_ncpu = kv(s, "ncpu"); h_load = kv(s, "loadavg"); h_gov = kv(s, "governor")
        h_sha = kv(s, "sha"); h_engine = kv(s, "engine_bin"); h_fullms = kv(s, "full_ms")
      }
    }

    # 2. One `TABLE <shape> flavor=.. leg=.. n=..` line per shape (the suite prints each one twice,
    #    once through measured() and once bare): the medians with their min..max.
    # 2. The table: one line per shape, the medians with their [min..max]. A line presents itself as a
    #    table row by its `TABLE <shape>` word and its rates; the columns are what this report needs, and
    #    a line that looks like a table row without carrying them is `malformed` — the report format of
    #    tests/bench_throughput.rs moved and the parser has to move with it, rather than the nightly
    #    quietly publishing a table with a shape missing from it.
    if (index(line, "TABLE ") && index(line, "events_s=")) {
      s = substr(line, index(line, "TABLE ") + 6)
      ntok = split(s, w, " ")          # the suite pads the shape with {:<9}: runs of spaces collapse
      shape = w[1]
      t_flavor[shape] = ""; t_leg[shape] = ""; nn = ""; rb = ""; cs = ""
      for (i = 2; i <= ntok; i++) {
        if (t_flavor[shape] == "" && w[i] ~ /^flavor=/) { sub(/^flavor=/, "", w[i]); t_flavor[shape] = w[i] }
        else if (t_leg[shape] == "" && w[i] ~ /^leg=/) { sub(/^leg=/, "", w[i]); t_leg[shape] = w[i] }
        else if (nn == "" && w[i] ~ /^n=/) { sub(/^n=/, "", w[i]); nn = w[i] }
        else if (rb == "" && w[i] ~ /^rebuilds=/) { sub(/^rebuilds=/, "", w[i]); rb = w[i] }
        else if (cs == "" && w[i] ~ /^cascades=/) { sub(/^cascades=/, "", w[i]); cs = w[i] }
      }
      if (shape == "" || t_flavor[shape] == "" || t_leg[shape] == "" || nn == "") { malformed++; next }
      if (shape in seen) next
      seen[shape] = 1; order[++shapes] = shape
      t_n[shape] = nn + 0; t_rebuilds[shape] = rb + 0; t_cascades[shape] = cs + 0
      ncol = split("events_s rows_s seen_s flushes_s rows_per_flush cpu_cores rss_med_mib rss_peak_mib", C, " ")
      for (i = 1; i <= ncol; i++) {
        med[shape, C[i]] = kv(s, C[i])
        np = split(rngtext(s, C[i]), RP, /[.][.]/)
        lo[shape, C[i]] = np == 2 ? RP[1] : ""
        hi[shape, C[i]] = np == 2 ? RP[2] : ""
      }
    }

    # 3. The windows themselves: `bench row shape=.. rep=..` per measured window. The table claims a
    #    round count; this is the independent count of the same thing.
    if (index(line, "bench row shape=")) {
      s = substr(line, index(line, "bench row shape="))
      sh = kv(s, "shape")
      if (sh != "") wins[sh]++
    }

    # 4. libtest: the fail-closed net (a verdict can be pushed off its own line by the suite), the
    #    fact that the test started, and any SKIP of it.
    if (line ~ /test result: /) {
      res_lines++
      if (line ~ /test result: FAILED/ || index(line, "0 failed;") == 0) failed = 1
      if (index(line, "0 ignored;") == 0) ignored = 1
    }
    if (index(line, "test " test_name " ...")) started = 1
    # The SKIP line carries the real libtest name, with the scenario label in brackets when they
    # differ. Accept the old label-only shape too, and the bracketed label on the new shape.
    if (index(line, "SKIP " test_name) || index(line, "SKIP " hdr_test) ||
        index(line, " [" hdr_test "]:")) skipped = 1
  }
  END {
    printf "## %s\n\n", title

    if (!res_lines) { printf "::error::%s holds no libtest `test result:` line: the run step never reached a verdict, so nothing here was measured\n", logs; bad++ }
    if (failed) { printf "::error::%s: the suite %s did not pass (a `test result:` line without `0 failed;`): a window that failed its own sanity floor measures nothing\n", logs, test_name; bad++ }
    if (ignored) { printf "::error::%s: %s was counted ignored by libtest: an ignored test never ran, and this job has no allowlist for a skipped measurement\n", logs, test_name; bad++ }
    if (!started) { printf "::error::%s: no `test %s ...` line: the run step did not run this leg at all (renamed, or filtered out of the cargo invocation)\n", logs, test_name; bad++ }
    if (skipped) { printf "::error::%s: %s printed SKIP: the leg skipped instead of measuring (its servers or its DSNs were not there)\n", logs, hdr_test; bad++ }
    if (malformed) { printf "::error::%s: %d TABLE line(s) do not have the flavor=/leg=/n= columns this script reads: the report format of tests/bench_throughput.rs changed and the parser has to move with it\n", logs, malformed; bad++ }
    if (!hdr) {
      printf "::error::%s holds no `bench start test=%s leg=%s` header: the suite never started this leg, so the table below has no comparability controls (seed, budget, rounds) and cannot be published\n", logs, hdr_test, leg_label
      bad++
    } else {
      if (h_engine == "" || h_engine ~ /^none/) {
        printf "::error::the run header reports engine_bin=%s: the harness spawned no real engine, so these rates are not the engine%s\n", (h_engine == "" ? "empty" : h_engine), "\047s"
        bad++
      }
      if (isnum(h_reps) && h_reps + 0 < rounds) {
        printf "::error::the job promised %s rounds per shape and the run header says reps=%s: fewer windows than the nightly advertises, so the median below is not the published one (LAZYVIEW_TEST_BENCH_REPS)\n", rounds, h_reps
        bad++
      }
    }

    # Every shape the nightly reports must be in the table, of this flavor and this leg.
    nreq = split(required, rq, " ")
    for (i = 1; i <= nreq; i++) {
      sh = rq[i]
      if (!(sh in seen)) {
        printf "::error::the throughput table is missing the shape %s (leg=%s, flavor=%s): tests/common/benchwork.rs measures it, so it was renamed, filtered out by LAZYVIEW_TEST_BENCH_SHAPES, or its views never reached ready — a report that quietly stopped measuring one shape must not go out as the nightly%s\n", sh, leg_label, flavor, "\047s"
        bad++
        continue
      }
      if (t_leg[sh] != leg_label) {
        printf "::error::shape %s reports leg=%s; this job is the %s leg: the log and the job disagree about what was measured\n", sh, t_leg[sh], leg_label
        bad++
      }
      if (t_flavor[sh] != flavor) {
        printf "::error::shape %s reports flavor=%s; this job is flavor=%s: the table would attribute these rates to the wrong server\n", sh, t_flavor[sh], flavor
        bad++
      }
      if (t_n[sh] < 1) {
        printf "::error::shape %s reports n=%s: a shape with no measured window has no median to publish\n", sh, t_n[sh]
        bad++
      } else if (!(sh in wins)) {
        printf "::error::shape %s: the run wrote no `bench row shape=%s` window line, so the table%s claim has nothing behind it\n", sh, sh, "\047s"
        bad++
      } else if (wins[sh] != t_n[sh]) {
        printf "::error::shape %s: the table says n=%s rounds but the run wrote %s `bench row` window(s): the report does not agree with itself\n", sh, t_n[sh], wins[sh]
        bad++
      }
      if (!isnum(med[sh, "events_s"]) || med[sh, "events_s"] + 0 <= 0) {
        printf "::error::shape %s: events_s median %s is not a positive rate: no binlog event was applied during the window\n", sh, med[sh, "events_s"]
        bad++
      }
      if (!isnum(med[sh, "rows_s"]) || med[sh, "rows_s"] + 0 <= 0) {
        printf "::error::shape %s: rows_s median %s is not a positive rate: no materialized row was written during the window\n", sh, med[sh, "rows_s"]
        bad++
      }
    }

    # The context block: what these numbers were taken on, so a reader of docs/performance.md can tell
    # a slow engine from a busy runner.
    printf "Advisory nightly measurement of `%s` (%s leg, flavor `%s`): the engine runs as its own\n", test_name, leg_label, flavor
    printf "process, the load comes from the seeded writers of `tests/common/benchwork.rs`, and every rate\n"
    printf "is a delta of the engine%s own `/metrics` counters over one measured window. Nothing on this\n", "\047s"
    printf "page gates anything: **a slower number is never red** — only a run that cannot be trusted is.\n\n"
    n = split(ctx, CL, "\n")
    for (i = 1; i <= n; i++) printf "    %s\n", CL[i]
    printf "\n"
    if (hdr) {
      printf "Run: `cargo test --release --test bench_throughput -- --exact %s` on sha `%s`, seed `%s`,\n", test_name, h_sha, h_seed
      printf "budget %s rows per window, %s rounds per shape, %s writer connections, min window %s s,\n", h_rows, h_reps, h_writers, h_minw
      printf "full refresh `%s ms`, pin `%s`, ncpu %s, governor `%s`, loadavg at start `[%s]`, engine `%s`.\n\n", h_fullms, h_pin, h_ncpu, h_gov, h_load, h_engine
    }

    printf "| shape | rounds | events/s | spread | rows/s | spread | flushes/s | rows/flush | cpu cores | RSS med MiB | RSS peak MiB | rebuilds | cascades |\n"
    printf "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n"
    for (i = 1; i <= nreq; i++) {
      sh = rq[i]
      if (!(sh in seen)) continue
      es = relspread(med[sh, "events_s"], lo[sh, "events_s"], hi[sh, "events_s"])
      rs = relspread(med[sh, "rows_s"], lo[sh, "rows_s"], hi[sh, "rows_s"])
      printf "| %s | %d | %s [%s..%s] | %s | %s [%s..%s] | %s | %s | %s | %s | %s | %s | %d | %d |\n", \
        sh, t_n[sh], f0(med[sh, "events_s"]), f0(lo[sh, "events_s"]), f0(hi[sh, "events_s"]), \
        (es < 0 ? "?" : sprintf("%.0f%%", es)), \
        f0(med[sh, "rows_s"]), f0(lo[sh, "rows_s"]), f0(hi[sh, "rows_s"]), \
        (rs < 0 ? "?" : sprintf("%.0f%%", rs)), \
        f1(med[sh, "flushes_s"]), f0(med[sh, "rows_per_flush"]), f2(med[sh, "cpu_cores"]), \
        f0(med[sh, "rss_med_mib"]), f0(med[sh, "rss_peak_mib"]), t_rebuilds[sh], t_cascades[sh]
      if (es >= spread_warn * 1.0)
        printf "::warning title=Nightly throughput::%s (%s/%s): the rounds disagree by %.0f%% on events/s (%s .. %s around a median of %s) — the median stands, but read the shape%s number as rough this night\n", sh, flavor, leg_label, es, f0(lo[sh, "events_s"]), f0(hi[sh, "events_s"]), f0(med[sh, "events_s"]), "\047s"
      if (rs >= spread_warn * 1.0)
        printf "::warning title=Nightly throughput::%s (%s/%s): the rounds disagree by %.0f%% on rows/s (%s .. %s around a median of %s) — the median stands, but read the shape%s number as rough this night\n", sh, flavor, leg_label, rs, f0(lo[sh, "rows_s"]), f0(hi[sh, "rows_s"]), f0(med[sh, "rows_s"]), "\047s"
    }
    printf "\n"

    # The runner was busy: context for every column above, and the reason a whole night of numbers can
    # move together. A warning, never red (the owner: a slower number is never red).
    if (hdr && isnum(h_load) && isnum(h_ncpu)) {
      one = h_load; sub(/ .*/, "", one)
      if (one + 0 > h_ncpu + 0)
        printf "::warning title=Nightly throughput::the runner had loadavg %s over %s cpus when the window started: every rate above is as the shared runner allowed it, not as the engine allows it\n", one, h_ncpu
    }
    if (match(ctx, /io=some avg10=[0-9.]+/)) {
      v = substr(ctx, RSTART, RLENGTH); sub(/.*=/, "", v)
      if (isnum(v) && v + 0 > psi_warn * 1.0)
        printf "::warning title=Nightly throughput::the runner stalled on IO for %s%% of the last 10 s (PSI some avg10, /proc/pressure/io): these rates are IO-bound by the runner, not by the engine\n", v
    }
    if (match(ctx, /cpu=some avg10=[0-9.]+/)) {
      v = substr(ctx, RSTART, RLENGTH); sub(/.*=/, "", v)
      if (isnum(v) && v + 0 > psi_warn * 1.0)
        printf "::warning title=Nightly throughput::the runner stalled on CPU for %s%% of the last 10 s (PSI some avg10, /proc/pressure/cpu): these rates are CPU-starved by the runner, not by the engine\n", v
    }

    # The machine-readable twin of the table, for the regression guard (see --cells in the header). It is
    # written only after every trust check above and only when all of them passed, so the one gate over
    # "may these numbers be believed" stays in this file: the guard re-reads no log and re-judges no
    # trust, it reads these lines, and when they are absent it says it cannot judge rather than saying
    # green. One flat layout, shared with the committed baseline scripts/throughput-baseline.tsv, because
    # a baseline is nights of these files with their provenance kept:
    #   M <night> <key> <value>          the machine and the recipe these rates were taken with
    #   C <night> <leg> <flavor> <shape> <metric> <median> <min> <max> <rounds>
    # Only the two rates the guard gates are emitted — a baseline of columns nobody compares is a
    # baseline nobody reads.
    if (cells_out != "" && !bad) {
      night = (night_opt != "" ? night_opt : h_sha)
      nl = split(ctx, CX, "\n")
      runl = ""; loadl = ""
      for (i = 1; i <= nl; i++) {
        if (CX[i] ~ /^runner=/) runl = CX[i]
        else if (CX[i] ~ /^loadavg=/) loadl = CX[i]
      }
      p = index(loadl, "psi=")
      m("type", field(runl, "runner") "/" field(runl, "arch") "/" field(runl, "image") "/" field(runl, "cores"))
      m("runner", runl)
      m("psi", p ? substr(loadl, p + 4) : "unavailable")
      one = h_load; sub(/ .*/, "", one)
      m("loadavg", one); m("ncpu", h_ncpu); m("sha", h_sha)
      m("controls", "rows=" h_rows " writers=" h_writers " reps=" h_reps " full_ms=" h_fullms \
                    " pin=" h_pin " governor=" h_gov)
      m("leg", leg_label); m("flavor", flavor)
      for (i = 1; i <= shapes; i++) {
        sh = order[i]
        for (j = 1; j <= 2; j++) {
          mt = (j == 1 ? "events_s" : "rows_s")
          printf "C\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", night, leg_label, flavor, sh, mt, \
                 med[sh, mt], lo[sh, mt], hi[sh, mt], t_n[sh] >> cells_out
        }
      }
      close(cells_out)
      printf "throughput cells: %d shape(s) x 2 rate(s) written for the regression guard (%s)\n", shapes, cells_out
    }

    if (bad) {
      printf "throughput check: %d problem(s) above — the report is NOT publishable (advisory job: nothing a pull request waits on)\n", bad
      exit 1
    }
    printf "throughput check: %d shape(s), %s rounds each, flavor %s leg %s: the report is trustworthy (rates are a report, never a budget)\n", nreq, (hdr ? h_reps : rounds), flavor, leg_label
    exit 0
  }
  ' "${logs[@]}"
}

# The JSON artifact of the same run (LAZYVIEW_TEST_BENCH_JSON): the table is for the reader, this file
# is the machine-readable copy the throughput plan's budgets (PR5) are built from. Streamed, never
# parsed whole (the host is shared).
check_json() {
  local f=$1 missing="" sh total=0 jsha
  [ -s "$f" ] || { echo "::error::$f missing or empty: the run wrote no JSON artifact (LAZYVIEW_TEST_BENCH_JSON never reached the report step)"; return 1; }
  for sh in $SHAPES; do
    local c
    c=$(awk -v want="$sh" 'index($0, "\"shape\": \"" want "\"") { n++ } END { print n + 0 }' "$f")
    [ "$c" -gt 0 ] || missing="$missing $sh"
    total=$((total + c))
  done
  if [ -n "$missing" ]; then
    echo "::error::$f holds no window for the shape(s)$missing: the artifact and the table disagree about what was measured"
    return 1
  fi
  jsha=$(awk -F'"' '/"sha":/ { print $4; exit }' "$f")
  [ -n "$jsha" ] || { echo "::error::$f names no build sha: the artifact cannot say what it was built from"; return 1; }
  echo "throughput json ok: $f holds $total window(s) over $(printf '%s\n' $SHAPES | wc -w) shape(s), build $jsha"
  return 0
}

# ---- the self-test -------------------------------------------------------------------------------------
# The line shapes are the contract of tests/bench_throughput.rs and tests/common/engineproc.rs: a
# fixture per case the gate must decide, each one a log with libtest's verdict interleaved with the
# suite's own MEASURED output. Two blocks before the fixtures pin this script's vocabulary to that source
# — the shapes it must require, and the four names it greps the log for — because a fixture that invents a
# name asserts a line the real run never writes: the guard's finding on #676, where a source-leg header
# name taken from the script's own expectation made a self-test green and a nightly publish nothing.
# Fixtures only: no cargo, no servers. `lint` runs it.
self_test() {
  local rc=0 dir good measured
  err() { echo "::error title=throughput-check self-test::$*" >&2; rc=1; }
  say() { echo "  ok: $*"; }
  [ -f tests/common/benchwork.rs ] || { echo "::error title=throughput-check self-test::tests/common/benchwork.rs is not here: run it from the repo root (it is the list of shapes this script must require)" >&2; return 1; }
  dir=$(mktemp -d "${TMPDIR:-/tmp}/throughput-check-selftest.XXXXXX") || { echo "cannot make a fixture dir" >&2; return 1; }
  # shellcheck disable=SC2064  # expand $dir now, so every exit path cleans its own fixtures
  trap "rm -rf '$dir'" EXIT

  # The host's own pressure must not reach any case (#694): every $SELF below reads these fixed
  # readings instead of /proc/pressure, so the self-test decides the same way on a saturated machine as
  # on an idle one. Calm here (under the default --psi-warn 25); the busy side is case 9.
  mkdir -p "$dir/pressure" \
    || { echo "::error title=throughput-check self-test::cannot make the PSI fixture dir" >&2; return 1; }
  printf 'some avg10=1.20 avg60=1.10 avg300=1.05 total=1234567\n'  > "$dir/pressure/cpu"
  printf 'some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n'        > "$dir/pressure/memory"
  printf 'some avg10=0.35 avg60=0.77 avg300=2.53 total=8901234\n'  > "$dir/pressure/io"
  export PSI_ROOT="$dir/pressure"

  # The shapes this script requires by default are the ones the suite measures. The pair can disagree,
  # and when it does the nightly reports a shape it no longer measures, or drops one silently.
  measured=$(sed -n 's/^[[:space:]]*name: "\([a-z_]*\)".*/\1/p' tests/common/benchwork.rs | tr '\n' ' ' | sed 's/^ *//; s/ *$//')
  [ -n "$measured" ] || { echo "::error title=throughput-check self-test::tests/common/benchwork.rs names no shape: this rule cannot say what the suite measures" >&2; return 1; }
  [ "$measured" = "$DEFAULT_SHAPES" ] \
    || err "tests/common/benchwork.rs measures [$measured] and the default of --shapes is [$DEFAULT_SHAPES]: move them together"
  say "the default --shapes is tests/common/benchwork.rs shapes() ($measured)"

  # And the four log names are the suite's, not this script's — a fixture that printed the script's own
  # guess would assert a header no real run ever writes (the guard of #676 found exactly that: the source
  # leg's header carries the label `run(Leg::Source, ...)` hands scenario(), while libtest prints the
  # test's `fn` name, and those two differ for that leg). So every name is read back out of
  # tests/bench_throughput.rs: `run(Leg::X, "label")` for the header and SKIP lines, `fn name()` for the
  # libtest lines. Rename either side and the self-test goes red instead of the nightly going quiet.
  [ -f tests/bench_throughput.rs ] \
    || { echo "::error title=throughput-check self-test::tests/bench_throughput.rs is not here: run it from the repo root (it is where every name this script greps the log for is written)" >&2; return 1; }
  pin_name() { # <grep -E pattern> <what it is> <the name this script uses>
    grep -Eq "$1" tests/bench_throughput.rs \
      || err "tests/bench_throughput.rs has no $2 for [$3]: this script would grep the log for a name the suite never prints (looked for: $1)"
  }
  pin_name "run\(Leg::Source, *\"$HDR_SOURCE\"\)" "source-leg scenario label" "$HDR_SOURCE"
  pin_name "run\(Leg::PgTarget, *\"$HDR_PG\"\)" "target-leg scenario label" "$HDR_PG"
  pin_name "^fn $TEST_SOURCE\(\)" "source-leg test function" "$TEST_SOURCE"
  pin_name "^fn $TEST_PG\(\)" "target-leg test function" "$TEST_PG"
  say "the four log names are the suite's: headers $HDR_SOURCE / $HDR_PG, libtest $TEST_SOURCE / $TEST_PG"

  # A fixture log of one leg: header, one window line per round plus one TABLE line per shape, the
  # libtest verdict pushed onto its own line by the suite printing while it ran.
  mk_log() {  # <file> <source|pg> <flavor> <rounds> [drop-shape] [tail]
    local f=$1 legkind=$2 flavor=$3 rounds=$4 drop=${5:-} tail=${6:-} sh rep tn lbl winlbl htn
    if [ "$legkind" = source ]; then tn=$TEST_SOURCE; lbl=Source; winlbl=source; htn=$HDR_SOURCE
    else tn=$TEST_PG; lbl=PgTarget; winlbl=pg; htn=$HDR_PG; fi
    {
      echo "   Compiling lazyview v0.1.0 (/home/runner/work/lazyview/lazyview)"
      echo "    Finished release profile [optimized] target(s) in 4m 12s"
      echo "     Running tests/bench_throughput.rs (target/release/deps/bench_throughput-1a2b3c4d)"
      echo ""
      echo "running 1 test"
      echo "test $tn ... MEASURED bench start test=$htn leg=$lbl engine_bin=target/release/lazyview seed=9160420757268868486 rows=6000 reps=$rounds writers=2 full_ms=0 min_window_s=5 pin=off ncpu=4 loadavg=[5.62 2.72 1.06] governor=performance sha=abc1234 epoch=1795642778 elapsed=5.09ms"
      for sh in $SHAPES; do
        [ "$sh" = "$drop" ] && continue
        for rep in $(seq 1 "$rounds"); do
          echo "MEASURED bench row shape=$sh flavor=$flavor leg=$winlbl rep=$rep seed=1 budget=6000 window_s=6.10 write_s=2.10 catchup_s=4.00 events_s=5000 seen_s=20000 rows_s=9000 flushes_s=5.0 rows_per_flush=900.0 cpu_cores=0.80 rss_med_mib=120 rss_peak_mib=133 full_rebuilds=0 bp=0 lag_over_budget=0 cascade_rows=0"
        done
        echo "MEASURED TABLE $sh     flavor=$flavor leg=$lbl n=$rounds rebuilds=0 cascades=0 events_s=5000 [4900..5100] rows_s=9000 [8800..9200] seen_s=20000 [19000..21000] flushes_s=5.0 [4..6] rows_per_flush=900.0 [880..920] cpu_cores=0.80 [1..1] rss_med_mib=120 [110..130] rss_peak_mib=133 [130..140] catchup_s=4.00 [4.00..4.00]"
        echo "TABLE $sh     flavor=$flavor leg=$lbl n=$rounds rebuilds=0 cascades=0 events_s=5000 [4900..5100] rows_s=9000 [8800..9200] seen_s=20000 [19000..21000] flushes_s=5.0 [4..6] rows_per_flush=900.0 [880..920] cpu_cores=0.80 [1..1] rss_med_mib=120 [110..130] rss_peak_mib=133 [130..140] catchup_s=4.00 [4.00..4.00]"
      done
      echo "MEASURED bench json: $dir/bench.json ($(printf '%s\n' $SHAPES | wc -w) shapes x rounds)"
      [ -n "$tail" ] && printf '%s\n' "$tail"
      echo "test $tn ..."
      echo "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 132.45s"
    } > "$f"
  }
  mk_json() {  # <file> <flavor> <rounds> [drop-shape]
    local f=$1 flavor=$2 rounds=$3 drop=${4:-} sh rep first=1
    {
      echo "{"
      echo '  "test": "bench_throughput",'
      echo '  "sha": "abc1234",'
      echo '  "windows": ['
      for sh in $SHAPES; do
        [ "$sh" = "$drop" ] && continue
        for rep in $(seq 1 "$rounds"); do
          [ "$first" = 1 ] || echo ","
          first=0
          printf '    {"shape": "%s", "flavor": "%s", "leg": "source", "rep": %s, "catchup_s": 4.0, "events_s": 5000, "rows_s": 9000}\n' "$sh" "$flavor" "$rep"
        done
      done
      echo "  ]"
      echo "}"
    } > "$f"
  }

  good=$dir/good.log
  mk_log "$good" source mysql97 3
  mk_json "$dir/bench.json" mysql97 3

  # Every trust site is asserted by its MESSAGE, not just by a red exit: the fixtures that must refuse a
  # report each trigger several errors at once, and a case that only checks "something was red" still
  # passes when one check is deleted and another fires. tmp/mutation-check-throughput.sh turns one
  # `::error::` site into a benign `::note::` at a time and requires this self-test to go red, which is
  # only true when every case names the error it is about.
  must_refuse() {  # <desc> <distinctive text of the expected error> <args for the script...>
    local desc=$1 want=$2 out rc2=0
    shift 2
    out=$("$SELF" "$@" 2>&1) || rc2=$?
    [ $rc2 != 0 ] || { err "$desc exited 0: $out"; return; }
    grep -q "::error::.*$want" <<<"$out" \
      || err "$desc printed no ::error:: about '$want' (it refused for some other reason, or the check is gone): $out"
  }

  # 1. a trustworthy run: exit 0, one row per shape, the runner recorded beside the rates.
  out=$("$SELF" --leg source --flavor mysql97 --rounds 3 --json "$dir/bench.json" "$good") \
    || { err "a good log exited $? (it must exit 0): $out"; }
  for sh in $SHAPES; do grep -q "^| $sh |" <<<"$out" || err "the table of a good log has no row for $sh"; done
  grep -q '^    runner=' <<<"$out" || err "the summary records no runner line: a rate without its machine is an anecdote"
  grep -q 'psi=' <<<"$out" || err "the summary records no PSI/IO line (the brief: the PSI/IO of the runner is recorded)"
  grep -q 'build_sha=' <<<"$out" || err "the summary records no build sha"
  grep -q 'loadavg=' <<<"$out" || err "the summary records no loadavg"
  say "a good log: exit 0, one row per shape, the runner type + build sha + PSI/IO recorded"

  # 2. a slower number is NEVER red: the same log with rates a thousand times lower.
  sed -e 's/events_s=5000/events_s=5/g' -e 's/rows_s=9000/rows_s=1/g' -e 's/"events_s": 5000/"events_s": 5/g' \
      -e 's/"rows_s": 9000/"rows_s": 1/g' "$good" > "$dir/slow.log"
  sed -e 's/"events_s": 5000/"events_s": 5/g' -e 's/"rows_s": 9000/"rows_s": 1/g' "$dir/bench.json" > "$dir/slow.json"
  "$SELF" --leg source --flavor mysql97 --rounds 3 --json "$dir/slow.json" "$dir/slow.log" >/dev/null \
    || err "a slow run was red: the nightly publishes rates, it does not budget them (a slower number is never red)"
  say "a run a thousand times slower is not red"

  # 3. a shape missing from the table, and a run that never reached a verdict.
  mk_log "$dir/missing.log" source mysql97 3 aggregate
  must_refuse "a log without the aggregate shape" "missing the shape aggregate" \
    --leg source --flavor mysql97 --rounds 3 "$dir/missing.log"
  say "a shape missing is an ::error::"

  grep -v 'test result: ok' "$good" > "$dir/nores.log"
  must_refuse "a log with no libtest result line" "holds no libtest" \
    --leg source --flavor mysql97 --rounds 3 "$dir/nores.log"
  # the test never ran at all (renamed, or filtered out of the cargo invocation), while its `test
  # result:` line is still there: only the absence of the `test <name> ...` line says so.
  grep -v '^test bench_throughput_shapes' "$good" > "$dir/norun.log"
  must_refuse "a log where the leg never started" "did not run this leg" \
    --leg source --flavor mysql97 --rounds 3 "$dir/norun.log"
  # and the comparability controls gone: a table with no `bench start` header has no seed, budget or
  # round count behind it, so its medians cannot be compared with any other night's.
  grep -v 'bench start test=' "$good" > "$dir/nohdr.log"
  must_refuse "a log with no bench start header" "never started this leg" \
    --leg source --flavor mysql97 --rounds 3 "$dir/nohdr.log"
  say "no result line, no test line and no run header are an ::error::"

  # 4. a red suite, an ignored test and a SKIP are each an ::error::.
  sed 's/0 failed; 0 ignored/1 failed; 0 ignored/' "$good" > "$dir/failed.log"
  must_refuse "a result line that reports failures" "did not pass" \
    --leg source --flavor mysql97 --rounds 3 "$dir/failed.log"
  sed 's/0 failed; 0 ignored/0 failed; 1 ignored/' "$good" > "$dir/ignored.log"
  must_refuse "a result line that counts the leg ignored" "was counted ignored by libtest" \
    --leg source --flavor mysql97 --rounds 3 "$dir/ignored.log"
  { echo "SKIP bench_throughput: LAZYVIEW_TEST_DSNS is not set"; cat "$good"; } > "$dir/skip.log"
  must_refuse "a log with a SKIP of the leg" "printed SKIP" \
    --leg source --flavor mysql97 --rounds 3 "$dir/skip.log"
  { echo "SKIP bench_throughput_shapes [bench_throughput]: LAZYVIEW_TEST_DSNS is not set"; cat "$good"; } > "$dir/skip-real.log"
  must_refuse "a log with a real-name SKIP and bracketed tag" "printed SKIP" \
    --leg source --flavor mysql97 --rounds 3 "$dir/skip-real.log"
  say "a failed, ignored or skipped leg is an ::error::"

  # 5. the report must agree with itself and with the job.
  mk_log "$dir/reps.log" source mysql97 1
  must_refuse "a run of 1 round beside a job that promised 3" "the job promised" \
    --leg source --flavor mysql97 --rounds 3 "$dir/reps.log"
  say "fewer rounds than promised is an ::error::"

  # one window line of three gone: the table claims a round the run never wrote.
  mk_log "$dir/nrows.log" source mysql97 3
  grep -vE 'bench row shape=cascade .* rep=3 ' "$dir/nrows.log" > "$dir/nrows2.log"
  must_refuse "a table claiming 3 rounds over 2 window lines" "the table says n=" \
    --leg source --flavor mysql97 --rounds 3 "$dir/nrows2.log"
  # all of them gone: the claim has nothing behind it at all.
  grep -v 'bench row shape=cascade' "$dir/nrows.log" > "$dir/nrows3.log"
  must_refuse "a table claiming rounds with no window line behind them" "claim has nothing behind it" \
    --leg source --flavor mysql97 --rounds 3 "$dir/nrows3.log"
  say "a round count no window line backs is an ::error::"

  # a table line that lost a column: the suite's report format moved, and the parser has to move too
  # (the alternative is a nightly that publishes a table with one shape silently missing from it).
  sed 's/ leg=Source//' "$dir/nrows.log" > "$dir/nocols.log"
  must_refuse "a TABLE line without its leg= column" "do not have the flavor=" \
    --leg source --flavor mysql97 --rounds 3 "$dir/nocols.log"
  # n=0: a shape that measured no window has no median to publish.
  sed 's/ n=3 / n=0 /' "$dir/nrows.log" > "$dir/nzero.log"
  must_refuse "a TABLE line that says n=0" "no measured window has no median" \
    --leg source --flavor mysql97 --rounds 3 "$dir/nzero.log"
  say "a malformed table line and n=0 are an ::error::"

  must_refuse "a mysql97 log reported as mariadb123" "attribute these rates to the wrong server" \
    --leg source --flavor mariadb123 --rounds 3 "$good"
  must_refuse "a source-leg log reported as the pg leg" "this job is the" \
    --leg pg --flavor mysql97 --rounds 3 "$good"
  mk_log "$dir/nobin.log" source mysql97 3 "" "MEASURED bench start test=bench_throughput leg=Source engine_bin=none (no binary) seed=1 rows=6000 reps=3 writers=2 full_ms=0 min_window_s=5 pin=off ncpu=4 loadavg=[1 1 1] governor=unknown sha=abc1234"
  must_refuse "a run whose header says engine_bin=none" "reports engine_bin=" \
    --leg source --flavor mysql97 --rounds 3 "$dir/nobin.log"
  say "a wrong flavor, a wrong leg or no engine binary is an ::error::"

  mk_log "$dir/zero.log" source mysql97 3
  sed 's/events_s=5000 \[4900\.\.5100\]/events_s=0 [0..0]/' "$dir/zero.log" > "$dir/zero2.log"
  must_refuse "a shape whose events/s median is 0" "not a positive rate: no binlog event" \
    --leg source --flavor mysql97 --rounds 3 "$dir/zero2.log"
  sed 's/rows_s=9000 \[8800\.\.9200\]/rows_s=0 [0..0]/' "$dir/zero.log" > "$dir/zero3.log"
  must_refuse "a shape whose rows/s median is 0" "not a positive rate: no materialized row" \
    --leg source --flavor mysql97 --rounds 3 "$dir/zero3.log"
  say "a rate of zero is an ::error::"

  # 6. the JSON artifact: a shape with no window, and no artifact at all.
  mk_json "$dir/j-missing.json" mysql97 3 setop
  must_refuse "a JSON artifact with no window for setop" "holds no window for the shape" \
    --leg source --flavor mysql97 --rounds 3 --json "$dir/j-missing.json" "$good"
  must_refuse "a JSON artifact that was never written" "wrote no JSON artifact" \
    --leg source --flavor mysql97 --rounds 3 --json "$dir/never-written.json" "$good"
  mk_json "$dir/j-nosha.json" mysql97 3; sed -i 's/"sha": "abc1234",/"sha": "",/' "$dir/j-nosha.json"
  must_refuse "a JSON artifact that names no build" "names no build sha" \
    --leg source --flavor mysql97 --rounds 3 --json "$dir/j-nosha.json" "$good"
  say "a JSON artifact missing a shape, missing, or nameless is an ::error::"

  # 7. the PostgreSQL target leg, the same rules over its own label.
  mk_log "$dir/pg.log" pg mysql97 3
  mk_json "$dir/pg.json" mysql97 3
  out=$("$SELF" --leg pg --flavor mysql97 --rounds 3 --json "$dir/pg.json" "$dir/pg.log") \
    || { err "a good pg-target log exited $? (it must exit 0): $out"; }
  grep -q 'PgTarget leg' <<<"$out" || err "the pg leg report does not name its leg: $out"
  say "the pg target leg reports under its own label"

  # 8. a spread over the bound warns, and warns only.
  sed 's/events_s=5000 \[4900\.\.5100\]/events_s=5000 [100..9000]/' "$good" > "$dir/noisy.log"
  out=$("$SELF" --leg source --flavor mysql97 --rounds 3 --json "$dir/bench.json" "$dir/noisy.log") \
    || err "a wide spread was red: a noisy runner is a warning, never a gate"
  grep -q '::warning title=Nightly throughput::.*the rounds disagree by' <<<"$out" \
    || err "a spread of 178 percent on events/s earned no ::warning:: naming the spread: the nightly would publish a rough median silently"
  # asserted on ITS OWN message, not on the absence of every warning: other warnings share this title (the
  # runner-starvation one of case 9 does), and a case about the spread bound has to stay about the bound.
  out=$("$SELF" --leg source --flavor mysql97 --rounds 3 --spread-warn 200 --json "$dir/bench.json" "$dir/noisy.log")
  grep -q '::warning title=Nightly throughput::.*the rounds disagree by' <<<"$out" \
    && err "a spread of 178 percent warned at --spread-warn 200: the bound is not read"
  say "a noisy shape warns and stays green"

  # 9. the runner-starvation warnings read the PSI root of the run, which --self-test pins to a fixture
  # (case 8's title is shared with them, and a host over --psi-warn used to make this script's own
  # self-test red: #694). Under the bound: no starvation warning, and the calm numbers are the fixture's.
  # Over it: one warning per resource, naming it and its percent, and still nothing red.
  out=$("$SELF" --leg source --flavor mysql97 --rounds 3 --json "$dir/bench.json" "$good") \
    || { err "a calm fixture PSI was red: runner starvation is a warning, never a gate: $out"; }
  grep -q 'psi=cpu=some avg10=1.20 ' <<<"$out" \
    || err "the report did not take its PSI from $PSI_ROOT (the fixture says cpu some avg10=1.20): $out"
  grep -qE '::warning title=Nightly throughput::.*the runner stalled on (CPU|IO) for' <<<"$out" \
    && err "the calm fixture (cpu 1.20, io 0.35) earned a runner-starvation warning: the case read the real /proc/pressure, not $PSI_ROOT"
  mkdir -p "$dir/pressure-busy" \
    || { echo "::error title=throughput-check self-test::cannot make the busy PSI fixture dir" >&2; return 1; }
  printf 'some avg10=61.5 avg60=55.0 avg300=50.0 total=1234567\n' > "$dir/pressure-busy/cpu"
  printf 'some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n'       > "$dir/pressure-busy/memory"
  printf 'some avg10=72.0 avg60=60.0 avg300=55.0 total=8901234\n' > "$dir/pressure-busy/io"
  out=$(PSI_ROOT="$dir/pressure-busy" \
        "$SELF" --leg source --flavor mysql97 --rounds 3 --json "$dir/bench.json" "$good") \
    || err "a busy runner was red: a stalled runner is context for the rates, never a gate (#694): $out"
  grep -q '::warning title=Nightly throughput::.*the runner stalled on CPU for 61.5%' <<<"$out" \
    || err "PSI cpu some avg10=61.5 over --psi-warn 25 earned no ::warning:: naming CPU and its percent: a night of CPU-starved rates would go out as the engine being slow"
  grep -q '::warning title=Nightly throughput::.*the runner stalled on IO for 72.0%' <<<"$out" \
    || err "PSI io some avg10=72.0 over --psi-warn 25 earned no ::warning:: naming IO and its percent: a night of IO-bound rates would go out as the engine being slow"
  say "runner starvation warns from the run's PSI root, under the bound it stays quiet"

  # 10. the CLI refuses to guess: no log, no flavor, a bad leg, an empty log.
  "$SELF" --leg source --flavor mysql97 >/dev/null 2>&1; [ $? = 2 ] || err "no log named exited $? (usage is 2)"
  "$SELF" --leg source "$good" >/dev/null 2>&1; [ $? = 2 ] || err "no --flavor exited $? (usage is 2): the table must say which server it measured"
  "$SELF" --leg oracle --flavor mysql97 "$good" >/dev/null 2>&1; [ $? = 2 ] || err "an unknown --leg exited $? (usage is 2)"
  : > "$dir/empty.log"
  out=$("$SELF" --leg source --flavor mysql97 "$dir/empty.log" 2>&1); [ $? = 1 ] \
    || err "an empty log exited $? (an untrustworthy report is 1)"
  grep -q '::error::.*teed no output' <<<"$out" \
    || err "an empty log printed no ::error:: saying the run wrote nothing: $out"
  say "usage and empty-input cases exit as documented"

  [ $rc = 0 ] && echo "throughput-check self-test: ok ($(printf '%s\n' $SHAPES | wc -w) shapes over $(grep -c 'exit 1' "$0") trust sites, both legs, the JSON artifact)"
  return $rc
}

if [ "$selftest" = 1 ]; then
  SELF=$(readlink -f "$0")
  self_test
  exit $?
fi

out=$(report)
rc=$?
printf '%s\n' "$out"
[ -n "$SUMMARY" ] && printf '%s\n' "$out" >> "$SUMMARY"
if [ -n "$JSON" ]; then
  check_json "$JSON" || rc=1
fi
exit "$rc"
