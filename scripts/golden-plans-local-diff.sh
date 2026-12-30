#!/usr/bin/env bash
# The golden plan-equivalence check, locally, before you push (PR0; the CI job
# `golden plans` runs exactly this comparison in CI).
#
# It answers one question: does your work change the plans of the corpus? It generates the dumps
# BOTH ways — the base (origin/main) planner over your corpus, and your planner over your corpus
# — with the ONE command (the lib test binary in dump mode, scripts/golden-plans.sh dump), and
# prints the diff with counts and seconds. Same plans: exit 0. Different plans: the diff and exit 1
# — in CI that is a red job unless the PR carries `plans-change`; locally the script always shows
# the diff and exits 1 so a wrapper can judge it, and you add the label if the move is planned.
#
#   scripts/golden-plans-local-diff.sh [BASE_REF]     BASE_REF default: origin/main
#
# Nothing lands in git: trees, binaries, the extracted corpus and dumps live under
# tmp/out/golden-plans/ (git-ignored). The base side is cached there under the SAME key the CI job
# uses (base sha + a hash of the generator and of your corpus), so the second run for the same base
# and corpus is instant; the head side always rebuilds (cargo is incremental). Builds use plain
# cargo by default; to route them through a custom builder (e.g. a host cargo shim that serializes builds through a
# docker rust container), set CARGO to that command — on the lv-super host the agents call it with
# CARGO=tmp/lvs-cargo.sh, which takes <tree-dir> <target-dir> <log-file> then cargo args.
#
# Timing (owner 2026-12-20: "we don't need to commit output for generator, unless it is slow"):
# every build and every dump run prints its seconds; the last line totals the GENERATION time
# (four dump runs), which is what the commit/no-commit decision hinges on.
set -euo pipefail
cd "$(dirname "$0")/.."

GP=tmp/out/golden-plans
mkdir -p "$GP"

# the builder: plain cargo by default; when CARGO is set to a different command, that command is
# called as CARGO <tree-dir> <target-dir> <log-file> test --locked --lib --no-run
# --message-format=json instead. It returns the lib test executable's path; the build log stays
# under $GP.
build_exe() { # <name> <tree-dir> -> echo exe path
  # one `local` per name: bash expands every word of the command BEFORE it assigns any of them,
  # so `local name=$1 target="$GP/$name-target"` reads $name while set -u still calls it unbound.
  local name=$1
  local tree=$2
  local target="$GP/$name-target"
  local log="$GP/$name-build.log"
  if [ -n "${CARGO:-}" ] && [ "$CARGO" != "cargo" ]; then
    echo "building $name via $CARGO (log: $log)" >&2
    "$CARGO" "$tree" "$target" "$log" test --locked --lib --no-run --message-format=json \
      || { echo "::error::the $name build failed (see $log):" >&2; tail -30 "$log" >&2; exit 1; }
    scripts/golden-plans.sh exe "$log"
  else
    scripts/golden-plans.sh build "$tree" "$target" 2>>"$log"
  fi
}

base_ref=${1:-origin/main}
git fetch -q origin "${base_ref#origin/}" 2>/dev/null || echo "note: fetch of $base_ref failed, comparing against the local ref" >&2
base=$(git rev-parse --verify "$base_ref^{commit}") || { echo "no commit for $base_ref" >&2; exit 2; }
# YOUR corpus, extracted once: both sides render it (the base's planner over your corpus), and the
# cache key names its fingerprint, so a base dump of another corpus is never reused for it
head_corpus=$GP/head-corpus
mkdir -p "$head_corpus"
scripts/golden-plans.sh extract . "$head_corpus"
key=$(scripts/golden-plans.sh key "$base" "$head_corpus")
base_plans=$GP/cache/$key
head_plans=$GP/head
mkdir -p "$base_plans" "$head_plans"

# ---- the base side (cached under the CI key) ------------------------------------------------------
if [ -s "$base_plans/plans-mysql.txt.corpus" ] && [ -s "$base_plans/plans-postgres.txt.corpus" ]; then
  echo "base plans: cache hit $base_plans (key $key)"
else
  rm -f "$base_plans"/plans-*
  scripts/golden-plans.sh base-tree "$GP/base-tree" "$base" HEAD
  base_exe=$(build_exe base "$GP/base-tree")
  chmod +x "$base_exe"
  # the base's planner over YOUR corpus (as CI does): the diff is pure planner drift
  scripts/golden-plans.sh dump "$base_exe" mysql    "$base_plans/plans-mysql.txt"     "$head_corpus"
  scripts/golden-plans.sh dump "$base_exe" postgres "$base_plans/plans-postgres.txt" "$head_corpus"
fi

# ---- the head side (the working tree, always rebuilt) ---------------------------------------------
if ! git diff --quiet HEAD -- src tests Cargo.toml Cargo.lock; then
  echo "note: the worktree differs from HEAD under src/tests — the head side builds and dumps THE WORKING TREE" >&2
fi
head_exe=$(build_exe head .)
chmod +x "$head_exe"
# the head binary reads the same corpus through LAZYVIEW_GOLDEN_CORPUS_DIR
scripts/golden-plans.sh dump "$head_exe" mysql    "$head_plans/plans-mysql.txt"     "$head_corpus"
scripts/golden-plans.sh dump "$head_exe" postgres "$head_plans/plans-postgres.txt" "$head_corpus"

# ---- the verdict -----------------------------------------------------------------------------------
echo "comparing $base (base) against the working tree (head), key $key"
scripts/golden-plans.sh compare "$base_plans" "$head_plans"
