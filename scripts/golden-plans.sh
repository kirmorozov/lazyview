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
#   scripts/golden-plans.sh key <commit-for-name> <corpus-dir>
#       the plans-cache key: golden-plans-<commit-for-name>-<hash>, the hash over the GENERATOR
#       of the CURRENT working tree (src/analyzer/tests/golden_plans.rs, scripts/golden-plans.sh,
#       scripts/extract-golden-corpus.py) AND the fingerprint of the corpus in <corpus-dir> (see
#       corpus_fp: the definitions in order and the catalog, never the labels). Cached base plans
#       are a function of all three — the base's planner, the command and the corpus it rendered —
#       so the key names all three: a pull request hits the entry `main` wrote for its base only
#       when it renders the same definitions over the same catalog, and an entry written for an
#       earlier head of the same pull request is never read for a head whose corpus moved (#1086:
#       the entry of a head with 627 definitions answered for a head with 632, a false "plans
#       moved"). Line shifts in a scanned file change labels only: same fingerprint, same key.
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
#       file exists with one `###` block per definition of <corpus-dir>/corpus.tsv), write the
#       corpus fingerprint beside it (<out-file>.corpus: "<fingerprint> <definitions>") and print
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
#       diff plans-{mysql,postgres}.txt of the two directories, on plan CONTENT. First the two
#       sides must have rendered the same corpus (their .corpus fingerprints): if not, no plan
#       comparison is possible and the exit is 1 whatever the label says — that is a stale or
#       mismatched base, not a plan move. Same corpus means the blocks pair up by position, so
#       the base's blocks are read under the head's labels: a pure relabel (only `### ` lines
#       differ, e.g. a line shift in a scanned file under a cached base) is reported as such and
#       passes; any other differing line is a plan move. Prints the first lines and the count per
#       family (into $GITHUB_STEP_SUMMARY too, when set). Exit 1 on a plan move, except with
#       PLANS_CHANGE=1 (the `plans-change` label): then the diff is reported and the exit is 0 —
#       the move was reviewed, that is what the label says.
#   scripts/golden-plans.sh --self-test
#       the comparison's own fixtures (no cargo; the `lint` job runs it): synthetic dumps through
#       `compare` and `key` exactly as CI calls them — identical, relabel only, a plan line moved
#       under relabelled blocks (with and without the label), different corpora (a definition
#       added, a catalog column changed), a dump without its fingerprint, and the keys of those
#       corpora.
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

# The corpus fingerprint of <corpus-dir>: what a dump is a function of besides the planner and
# the command — the definitions in corpus order and the catalog's tables. NOT the labels
# (file:line#name) and NOT the `# skipped:` notes: both carry source line numbers, which move with
# any edit above them in a scanned file while every definition stays the same.
corpus_fp() {
  local d=$1
  [ -f "$d/corpus.tsv" ] && [ -f "$d/catalog.tsv" ] \
    || die "no corpus at $d (run: golden-plans.sh extract <tree> $d)"
  { awk -F'\t' '$1 == "def" { print $3 }' "$d/corpus.tsv"
    echo '-- catalog'
    grep -v '^#' "$d/catalog.tsv" || true; } | sha256sum | cut -c1-16
}

# <dump-file>.corpus: the fingerprint of the corpus the dump rendered, and its definition count.
write_fp() {
  local fp
  fp=$(corpus_fp "$2")   # its own statement: a corpus without catalog.tsv stops here (set -e)
  echo "$fp $(corpus_count "$2/corpus.tsv")" > "$1.corpus"
}

# <base-file> read under <head-file>'s labels: the n-th `### ` line of the base replaced by the
# n-th of the head. Only meaningful when both rendered the same corpus (compare checks the
# fingerprints first): then block n is the same definition on both sides.
under_head_labels() {
  awk 'NR == FNR { if (/^### /) h[++n] = $0; next }
       /^### / { print h[++m]; next }
       { print }' "$2" "$1"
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
    sha=${2:?usage: golden-plans.sh key <commit-for-name> <corpus-dir>}
    corpus_dir=${3:?usage: golden-plans.sh key <commit-for-name> <corpus-dir>}
    sha=$(git rev-parse --verify -q "${sha}^{commit}") || die "key: no commit $2"
    fp=$(corpus_fp "$corpus_dir")
    genhash=$( { for f in "${GEN_FILES[@]}"; do gen_file "$f"; done; echo "corpus $fp"; } \
                 | sha256sum | cut -c1-16)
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
    mkdir -p "$(dirname "$out")"; rm -f "$out" "$out.corpus"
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
    write_fp "$out" "$corpus_dir"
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
    summary() { if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then printf '%s\n' "$@" >> "$GITHUB_STEP_SUMMARY"; fi; }
    rc=0; foreign=0
    for family in mysql postgres; do
      b="$base/plans-$family.txt"; h="$head/plans-$family.txt"
      for f in "$b" "$h"; do
        [ -s "$f" ] || die "compare: $f is missing or empty"
        [ -s "$f.corpus" ] || die "compare: $f.corpus is missing (a dump older than the corpus fingerprint: regenerate it with golden-plans.sh dump)"
      done
      read -r bfp bdefs < "$b.corpus"; read -r hfp hdefs < "$h.corpus"
      if [ "$bfp" != "$hfp" ]; then
        foreign=1
        echo "plans-$family.txt: the two sides rendered DIFFERENT corpora (base $bfp, $bdefs definitions; head $hfp, $hdefs definitions): no plan comparison is possible"
        summary "- \`plans-$family.txt\`: **different corpora** (base \`$bfp\`, $bdefs definitions; head \`$hfp\`, $hdefs definitions): no plan comparison is possible"
        continue
      fi
      if cmp -s "$b" "$h"; then
        echo "plans-$family.txt: identical"
        summary "- \`plans-$family.txt\`: identical ($(wc -l < "$h" | tr -d ' ') lines)"
        continue
      fi
      # The same corpus: block n is the same definition on both sides, so the base is read under
      # the head's labels and only plan content is counted. A label is file:line#name, so a line
      # shift above a definition in a scanned file relabels it without touching its plan.
      relabels=$(awk 'NR == FNR { if (/^### /) h[++n] = $0; next }
                      /^### / { if ($0 != h[++m]) c++ } END { print c + 0 }' "$h" "$b")
      n=$(diff <(under_head_labels "$b" "$h") "$h" | grep -c '^[<>]' || true)
      if [ "$n" = 0 ]; then
        echo "plans-$family.txt: relabel only: $relabels label(s) differ, every plan line is identical (first 10 labels, base -> head):"
        # head <(...) and NOT ... | head: see the diff below for why (SIGPIPE under pipefail)
        head -10 <(paste <(grep '^### ' "$b") <(grep '^### ' "$h") | awk -F'\t' '$1 != $2 { print substr($1, 5) " -> " substr($2, 5) }')
        summary "- \`plans-$family.txt\`: relabel only: $relabels label(s) differ (source lines moved), every plan line identical"
        continue
      fi
      rc=1
      echo "plans-$family.txt: $n plan line(s) differ (the base under the head's labels; $relabels label(s) differ besides)"
      # head <(diff ...) and NOT diff | head: diff writes its ~700 lines before head's 40, so head
      # closes the pipe first and diff dies of SIGPIPE. With `set -o pipefail` that pipeline answers
      # 141 and `set -e` kills the script BEFORE the label handling and the job summary below —
      # an unlabelled PR would be red for the wrong reason and a labelled one could never go green.
      # Process substitution keeps diff's status out of every pipeline.
      head -40 <(diff <(under_head_labels "$b" "$h") "$h")
      if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        { echo "- \`plans-$family.txt\`: **$n plan line(s) differ** (first 40 below)"
          echo '```diff'; head -40 <(diff <(under_head_labels "$b" "$h") "$h"); echo '```'; } >> "$GITHUB_STEP_SUMMARY"
      fi
    done
    if [ "$foreign" = 1 ]; then
      # Not a plan move, so the label does not cover it: the base plans were rendered over another
      # corpus (a cache entry or a local base that does not belong to this head) and say nothing
      # about the base's planner over the head's corpus.
      echo "::error::the base and head dumps rendered different corpora (above): no plan comparison is possible. This is a stale or mismatched base side (the plans-cache key names the corpus fingerprint, so CI should never pair them), not a plan move; the plans-change label does not apply."
      summary "- **no comparison**: the base and head dumps rendered different corpora; a tooling fault, not a plan move (the \`plans-change\` label does not apply)"
      exit 1
    fi
    if [ "$rc" = 1 ] && [ "${PLANS_CHANGE:-0}" = 1 ]; then
      echo "plans moved, but the PR carries the plans-change label: the diff above is the reviewed part of the PR"
      summary "- the \`plans-change\` label is on the PR: the diff above is reported, the job stays green"
      rc=0
    elif [ "$rc" = 1 ]; then
      echo "::error::the plans moved (above): a planner change that was not meant to change plans. If the move is planned, add the 'plans-change' label to the PR and re-run this check."
      summary "- no \`plans-change\` label: a planner change moved these plans without saying so"
    fi
    exit "$rc"
    ;;
  --self-test)
    work=$(mktemp -d "${TMPDIR:-/tmp}/golden-plans-selftest.XXXXXX")
    trap 'rm -rf "$work"' EXIT
    self="$TOOL_ROOT/scripts/golden-plans.sh"
    # a corpus: <dir> <line of the first definition> <type of t.n> [<extra definition>]
    mk_corpus() {
      mkdir -p "$1"
      { echo "# generated by scripts/extract-golden-corpus.py; do not edit by hand"
        printf '# skipped: tests/x.rs:%d ViewSpec::new(...) built at runtime\n' "$(( $2 + 30 ))"
        printf 'def\ttests/x.rs:%d#v\tCREATE VIEW v AS SELECT id FROM t\n' "$2"
        printf 'def\ttests/x.rs:%d#w\tCREATE VIEW w AS SELECT id, n FROM t\n' "$(( $2 + 4 ))"
        if [ -n "${4:-}" ]; then printf 'def\ttests/x.rs:%d#x\t%s\n' "$(( $2 + 8 ))" "$4"; fi
      } > "$1/corpus.tsv"
      { echo "# generated by scripts/extract-golden-corpus.py; do not edit by hand"
        printf 'col\tt\t0\tid\tint\tint\t0\t-\t-\n'
        printf 'col\tt\t-\tn\t%s\t%s\t1\t-\t-\n' "$3" "$3"
      } > "$1/catalog.tsv"
    }
    # both families' dumps of <corpus-dir> into <dir>; the last definition plans in <mode>
    mk_dump() {
      mkdir -p "$1"
      for family in mysql postgres; do
        awk -F'\t' -v last="$3" '$1 == "def" { n++; id[n] = $2; def[n] = $3 }
          END { for (i = 1; i <= n; i++) {
                  print "### " id[i]; print "def: " def[i]; print "plan:"
                  print "    mode: " (i == n ? last : "Incremental"); print "access:"; print "keyed by id" } }' \
          "$2/corpus.tsv" > "$1/plans-$family.txt"
        write_fp "$1/plans-$family.txt" "$2"
      done
    }
    fails=0
    # <name> <want rc> <want text> <PLANS_CHANGE> <base-dir> <head-dir>
    expect() {
      local out rc=0
      out=$(env -u GITHUB_STEP_SUMMARY PLANS_CHANGE="$4" bash "$self" compare "$5" "$6" 2>&1) || rc=$?
      if [ "$rc" = "$2" ] && grep -qF -- "$3" <<<"$out"; then
        echo "ok   $1"
      else
        echo "FAIL $1: rc $rc (want $2), output without '$3':"; printf '    %s\n' "${out//$'\n'/$'\n'    }"
        fails=$((fails + 1))
      fi
    }
    c=$work/corpus; d=$work/dump
    mk_corpus "$c/main" 10 int                     # the base's corpus
    mk_corpus "$c/shifted" 21 int                  # the same definitions, 11 lines further down
    mk_corpus "$c/added" 10 int 'CREATE VIEW x AS SELECT n FROM t'
    mk_corpus "$c/catalog" 10 bigint               # the same definitions over another table shape
    mk_dump "$d/main" "$c/main" Incremental
    mk_dump "$d/main-again" "$c/main" Incremental
    mk_dump "$d/shifted" "$c/shifted" Incremental
    mk_dump "$d/shifted-moved" "$c/shifted" Full
    mk_dump "$d/added" "$c/added" Incremental
    mk_dump "$d/catalog" "$c/catalog" Incremental
    mkdir -p "$d/no-fp"; cp "$d/main"/plans-*.txt "$d/no-fp/"
    expect "identical dumps pass"                0 "plans-mysql.txt: identical"         0 "$d/main" "$d/main-again"
    expect "a pure relabel passes"               0 "relabel only: 2 label(s) differ"    0 "$d/main" "$d/shifted"
    expect "a plan line under relabels is red"   1 "plans-mysql.txt: 2 plan line(s) differ" 0 "$d/main" "$d/shifted-moved"
    expect "... and says the plans moved"        1 "::error::the plans moved"           0 "$d/main" "$d/shifted-moved"
    expect "... and passes with plans-change"    0 "plans-change label"                 1 "$d/main" "$d/shifted-moved"
    expect "an added definition is no plan move" 1 "DIFFERENT corpora (base"            0 "$d/main" "$d/added"
    expect "... and the label does not pass it"  1 "the plans-change label does not apply" 1 "$d/main" "$d/added"
    expect "a catalog change is no plan move"    1 "DIFFERENT corpora (base"            0 "$d/main" "$d/catalog"
    expect "a dump without its fingerprint"      1 "plans-mysql.txt.corpus is missing"  0 "$d/no-fp" "$d/main"
    k_main=$(bash "$self" key HEAD "$c/main"); k_shifted=$(bash "$self" key HEAD "$c/shifted")
    k_added=$(bash "$self" key HEAD "$c/added"); k_catalog=$(bash "$self" key HEAD "$c/catalog")
    if [ "$k_main" = "$k_shifted" ]; then echo "ok   shifted labels keep the key"
    else echo "FAIL shifted labels changed the key: $k_main vs $k_shifted"; fails=$((fails + 1)); fi
    if [ "$k_main" != "$k_added" ] && [ "$k_main" != "$k_catalog" ] && [ "$k_added" != "$k_catalog" ]; then
      echo "ok   another corpus gets another key"
    else echo "FAIL keys: main $k_main, added $k_added, catalog $k_catalog"; fails=$((fails + 1)); fi
    [ "$fails" = 0 ] || { echo "golden-plans self-test: $fails case(s) failed" >&2; exit 1; }
    echo "golden-plans self-test: all cases pass"
    ;;
  *)
    sed -n '2,76p' "$0" >&2; exit 2;;
esac
