#!/usr/bin/env bash
# The golden plan-equivalence check (PR0), driven from ONE command.
#
# The plans are generated, never stored (owner 2026-12-20: "if generated, can we commit generator
# instead?"): the corpus is extracted by `scripts/extract-golden-corpus.py` into a directory the
# caller names (CI and scripts/golden-plans-local-diff.sh use their own run's output dir), and the
# code that replans it (src/analyzer/tests/golden_plans.rs) is what git holds. The lib test binary
# in dump mode is the ONE command that turns the corpus into plans: `LAZYVIEW_GOLDEN_DUMP=<family>
# LAZYVIEW_GOLDEN_OUT=<file> LAZYVIEW_GOLDEN_CORPUS_DIR=<dir> <lib-test-exe> --exact
# analyzer::tests::golden_plans::golden_plan_corpus_dump` (scripts/golden-plans.sh dump wraps it,
# times it and checks the result). The CI job `golden plans` (.github/workflows/ci.yml) generates
# the dumps of the merge base with origin/main and of the PR head and diffs them: same plans green,
# different plans red with the diff in the job summary, unless the PR carries the `plans-change`
# label. Both sides render the HEAD's corpus: the base side is the base's planner over the head's
# corpus, so the diff is pure planner drift. On a push to main nothing is compared (a push has no
# base to compare): the job regenerates the pushed commit's plans and writes them to the plans
# cache pull requests read (owner 2026-12-20: "ci can keep caching" — so a PR only generates its
# own side; a cache miss builds the base tree too). Locally, scripts/golden-plans-local-diff.sh
# does the same against origin/main before a push.
#
#   scripts/golden-plans.sh key <commit-for-name>
#       the plans-cache key: golden-plans-<commit-for-name>-<hash>, the hash over the GENERATOR
#       of the CURRENT working tree (src/analyzer/tests/golden_plans.rs, scripts/golden-plans.sh,
#       scripts/extract-golden-corpus.py). The same base commit and the same generator always give
#       the same key, so a pull request hits the entry `main` wrote for that commit even when the
#       PR itself EDITS the generator (the name is a commit, the hash is of the files the base
#       side renders).
#   scripts/golden-plans.sh base-tree <dest> <base-sha> [<head-ref>]
#       build the base side's tree at <dest>: the base's whole tree (git archive), then the head's
#       command overlaid on it — src/analyzer/tests/golden_plans.rs (head-ref, default HEAD) — and
#       the `mod golden_plans;` line if the base predates it. The base side is therefore the
#       BASE's planner over the HEAD's corpus, rendered by the HEAD's command. When the two
#       drifted so far that the head's command does not compile against the base, the build fails
#       and the job says so: that is a planned command change, and the `plans-change` label is its
#       way through.
#   scripts/golden-plans.sh extract <tree-dir> <out-dir>
#       run the extractor belonging to this script against <tree-dir>, writing corpus.tsv and
#       catalog.tsv into <out-dir>. GOLDEN_PLANS_TREE can point at a different code checkout: CI
#       uses it when the script itself is loaded from gp/tool (the workflow commit), so an old PR
#       head without the extractor is still scanned. The lib test binary reads the files through
#       LAZYVIEW_GOLDEN_CORPUS_DIR.
#   scripts/golden-plans.sh dump <lib-test-exe> <mysql|postgres> <out-file> <corpus-dir>
#       run the command once, timed; judge the run (libtest result line, the test ran by name, the
#       file exists with one `###` block per definition of <corpus-dir>/corpus.tsv) and print
#       "generated ... in Ns".
#   scripts/golden-plans.sh build <tree-dir> <target-dir>
#       CI-side leg: cargo test --lib --no-run in <tree-dir> (a git-archive tree) and print the
#       lib test executable's path. Plain cargo: the `golden plans` job installs the toolchain and
#       restores the shared rust-cache around this call. A local CARGO wrapper (tmp/lvs-cargo.sh)
#       can be supplied instead; it receives tree, target, log and the cargo arguments.
#   scripts/golden-plans.sh exe <json-or-log-file>
#       the lib test executable's path out of cargo's --message-format=json output (a merged log
#       with progress lines works too: jq reads it line-tolerantly). The local script builds
#       through tmp/lvs-cargo.sh, whose single log mixes both, and asks here.
#   scripts/golden-plans.sh compare <base-dir> <head-dir>
#       diff plans-{mysql,postgres}.txt of the two directories. Prints the first lines and the
#       diff count per family (into $GITHUB_STEP_SUMMARY too, when set). Exit 1 on any difference,
#       except with PLANS_CHANGE=1 (the `plans-change` label): then the diff is reported and the
#       exit is 0 — the move was reviewed, that is what the label says.
set -euo pipefail

# The script and the code under comparison can live in different checkouts. CI loads this file
# from gp/tool (the workflow commit) and sets GOLDEN_PLANS_TREE to the PR head checkout. Without
# the override, preserve the local behaviour: both roots are the script's own repository.
TOOL_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [ -n "${GOLDEN_PLANS_TREE:-}" ]; then
  TREE_ROOT=$(cd "$GOLDEN_PLANS_TREE" && pwd)
else
  TREE_ROOT=$TOOL_ROOT
fi
cd "$TREE_ROOT"

DUMP_TEST=analyzer::tests::golden_plans::golden_plan_corpus_dump
GEN_FILES=(src/analyzer/tests/golden_plans.rs scripts/golden-plans.sh scripts/extract-golden-corpus.py)
OVERLAY=(src/analyzer/tests/golden_plans.rs)
die() { echo "::error::golden-plans: $*" >&2; exit 1; }

# corpus definition count (the header lines are comments; the def lines carry the tag)
corpus_count() {
  awk -F'\t' '$1 == "def"' "$1" | wc -l | tr -d ' '
}

# the lib test executable out of `cargo test --lib --no-run --message-format=json` output; a
# merged log (tmp/lvs-cargo.sh writes json and progress to one file) reads line-tolerantly.
exe_of_json() {
  jq -rR 'fromjson? | select(.reason? == "compiler-artifact" and (.executable? != null)
              and .profile?.test == true and .target?.kind? == ["lib"]) | .executable' "$1" | tail -1
}

# The cache key describes the command and the tools actually used. Scripts come from the
# script's own checkout (the workflow commit in CI); the command comes from the code head when
# it has one, with the workflow's command as the fallback for a head predating #874.
gen_file() {
  local f=$1
  case $f in
    scripts/*)
      if [ -f "$TOOL_ROOT/$f" ]; then cat "$TOOL_ROOT/$f"; else printf 'ABSENT %s\n' "$f"; fi
      ;;
    *)
      if [ -f "$f" ]; then
        cat "$f"
      elif [ -f "$TOOL_ROOT/$f" ]; then
        cat "$TOOL_ROOT/$f"
      else
        printf 'ABSENT %s\n' "$f"
      fi
      ;;
  esac
}

case "${1:-}" in
  key)
    sha=${2:?usage: golden-plans.sh key <commit-for-name>}
    sha=$(git rev-parse --verify -q "${sha}^{commit}") || die "key: no commit $2"
    genhash=$( { for f in "${GEN_FILES[@]}"; do gen_file "$f"; done; } | sha256sum | cut -c1-16)
    echo "golden-plans-${sha}-${genhash}"
    ;;
  base-tree)
    dest=${2:?}; base=${3:?}; headref=${4:-HEAD}
    git rev-parse --verify -q "${base}^{commit}" >/dev/null || die "base-tree: no commit $base"
    git rev-parse --verify -q "${headref}^{commit}" >/dev/null || die "base-tree: no commit $headref"
    case $dest in ""|.|/|"$PWD") die "base-tree: refuse to overwrite '$dest'";; esac
    rm -rf "$dest"; mkdir -p "$dest"
    git archive "$base" | tar -x -C "$dest"
    if git cat-file -e "${headref}:src/analyzer/tests/golden_plans.rs" 2>/dev/null; then
      git archive "$headref" -- "${OVERLAY[@]}" | tar -x -C "$dest"
      command_from=$headref
    else
      # A PR head can predate #874. Its planner is still the code under comparison, but the
      # golden command is tooling and comes from the workflow checkout instead of failing archive.
      [ -f "$TOOL_ROOT/src/analyzer/tests/golden_plans.rs" ] \
        || die "base-tree: $headref has no golden command and the workflow tree has none"
      mkdir -p "$dest/src/analyzer/tests"
      cp "$TOOL_ROOT/src/analyzer/tests/golden_plans.rs" "$dest/src/analyzer/tests/golden_plans.rs"
      command_from="$TOOL_ROOT (workflow fallback)"
    fi
    tests_rs="$dest/src/analyzer/tests.rs"
    [ -f "$tests_rs" ] || die "base-tree: $base has no src/analyzer/tests.rs to hang the command on"
    grep -q '^mod golden_plans;' "$tests_rs" || echo 'mod golden_plans;' >> "$tests_rs"
    echo "base-tree: $base at $dest, command from $command_from"
    ;;
  extract)
    tree=${2:?usage: golden-plans.sh extract <tree-dir> <out-dir>}
    out=${3:?usage: golden-plans.sh extract <tree-dir> <out-dir>}
    tree=$(cd "$tree" && pwd)
    [ -f "$TOOL_ROOT/scripts/extract-golden-corpus.py" ] || die "extract: $TOOL_ROOT has no extractor"
    mkdir -p "$out"
    python3 "$TOOL_ROOT/scripts/extract-golden-corpus.py" --root "$tree" "$out"
    ;;
  dump)
    exe=${2:?}; family=${3:?}; out=${4:?}; corpus_dir=${5:?usage: golden-plans.sh dump <exe> <family> <out-file> <corpus-dir>}
    case $family in mysql|postgres) ;; *) die "dump: family must be mysql or postgres, got '$family'";; esac
    [ -x "$exe" ] || die "dump: $exe is not an executable (build the lib test binary first)"
    [ -f "$corpus_dir/corpus.tsv" ] || die "dump: no corpus at $corpus_dir/corpus.tsv (run: golden-plans.sh extract <tree> <corpus-dir>)"
    mkdir -p "$(dirname "$out")"; rm -f "$out"
    defs=$(corpus_count "$corpus_dir/corpus.tsv")
    [ "$defs" -gt 300 ] || die "dump: $corpus_dir/corpus.tsv holds only $defs definitions"
    t0=$(date +%s)
    log="$out.log"
    rc=0
    LAZYVIEW_GOLDEN_DUMP=$family LAZYVIEW_GOLDEN_OUT=$out LAZYVIEW_GOLDEN_CORPUS_DIR=$corpus_dir \
      "$exe" --exact "$DUMP_TEST" --color never > "$log" 2>&1 || rc=$?
    secs=$(( $(date +%s) - t0 ))
    # judge by the result line plus the name in the log (libtest splits a test line when the test
    # prints, so a single grepped "test NAME ... ok" is not a verdict)
    { [ "$rc" = 0 ] && grep -q "^test result: ok\. 1 passed; 0 failed" "$log"; } \
      || die "dump: $DUMP_TEST did not run and pass for $family (rc $rc, first lines):
$(head -20 "$log")"
    grep -qF -- "$DUMP_TEST" "$log" \
      || die "dump: $DUMP_TEST never appeared in the run of $exe (renamed? the filter selected nothing)"
    [ -s "$out" ] || die "dump: $out was never written for $family"
    blocks=$(grep -c '^### ' "$out" || true)
    [ "$blocks" = "$defs" ] \
      || die "dump: $out holds $blocks '###' blocks, not one per corpus definition ($defs)"
    echo "generated $family plans ($defs defs) in ${secs}s -> $out"
    ;;
  build)
    tree=${2:?}
    target=${3:-$tree/target}   # omit it on CI so the rust-cache step owns the dir; pass one under tmp/out locally
    # resolve to absolute paths before cd: the redirects below run inside ( cd "$tree" ), so a
    # relative $target would resolve against the tree dir, not the original cwd
    tree=$(cd "$tree" && pwd)
    target=$(cd "$(dirname "$target")" && pwd)/$(basename "$target")
    [ -f "$tree/Cargo.toml" ] || die "build: $tree is not a cargo tree"
    mkdir -p "$target"
    t0=$(date +%s)
    if [ -n "${CARGO:-}" ] && [ "$CARGO" != cargo ]; then
      "$CARGO" "$tree" "$target" "$target/build.json" test --locked --lib --no-run \
        --message-format=json || die "build: cargo test --lib --no-run failed in $tree (see $target/build.json)"
      : > "$target/build.err"
    else
      ( cd "$tree" && CARGO_TARGET_DIR="$target" cargo test --locked --lib --no-run \
          --message-format=json > "$target/build.json" 2> "$target/build.err" ) \
        || die "build: cargo test --lib --no-run failed in $tree (see $target/build.err)"
    fi
    echo "built the lib tests of $tree in $(( $(date +%s) - t0 ))s" >&2
    exe=$(exe_of_json "$target/build.json")
    [ -n "$exe" ] || die "build: no lib test executable in $target/build.json"
    echo "$exe"
    ;;
  exe)
    f=${2:?usage: golden-plans.sh exe <json-or-log-file>}
    exe=$(exe_of_json "$f")
    [ -n "$exe" ] || die "exe: no lib test executable in $f"
    echo "$exe"
    ;;
  compare)
    base=${2:?}; head=${3:?}
    [ -d "$base" ] && [ -d "$head" ] || die "compare: need two directories"
    rc=0
    for family in mysql postgres; do
      b="$base/plans-$family.txt"; h="$head/plans-$family.txt"
      for f in "$b" "$h"; do [ -s "$f" ] || die "compare: $f is missing or empty"; done
      n=$(diff "$b" "$h" | grep -c '^[<>]' || true)
      if [ "$n" = 0 ]; then
        echo "plans-$family.txt: identical"
        [ -n "${GITHUB_STEP_SUMMARY:-}" ] \
          && echo "- \`plans-$family.txt\`: identical ($(wc -l < "$h" | tr -d ' ') lines)" >> "$GITHUB_STEP_SUMMARY"
        continue
      fi
      rc=1
      echo "plans-$family.txt: $n diff line(s)"
      # head <(diff ...) and NOT diff | head: diff writes its ~700 lines before head's 40, so head
      # closes the pipe first and diff dies of SIGPIPE. With `set -o pipefail` that pipeline answers
      # 141 and `set -e` kills the script BEFORE the label handling and the job summary below —
      # an unlabelled PR would be red for the wrong reason and a labelled one could never go green.
      # Process substitution keeps diff's status out of every pipeline.
      head -40 <(diff "$b" "$h")
      if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        { echo "- \`plans-$family.txt\`: **$n diff line(s)** (first 40 below)"
          echo '```diff'; head -40 <(diff "$b" "$h"); echo '```'; } >> "$GITHUB_STEP_SUMMARY"
      fi
    done
    if [ "$rc" = 1 ] && [ "${PLANS_CHANGE:-0}" = 1 ]; then
      echo "plans moved, but the PR carries the plans-change label: the diff above is the reviewed part of the PR"
      [ -n "${GITHUB_STEP_SUMMARY:-}" ] \
        && echo "- the \`plans-change\` label is on the PR: the diff above is reported, the job stays green" >> "$GITHUB_STEP_SUMMARY"
      rc=0
    elif [ "$rc" = 1 ]; then
      echo "::error::the plans moved (above): a planner change that was not meant to change plans. If the move is planned, add the 'plans-change' label to the PR and re-run this check."
      [ -n "${GITHUB_STEP_SUMMARY:-}" ] \
        && echo "- no \`plans-change\` label: a planner change moved these plans without saying so" >> "$GITHUB_STEP_SUMMARY"
    fi
    exit "$rc"
    ;;
  *)
    sed -n '2,50p' "$0" >&2; exit 2;;
esac
