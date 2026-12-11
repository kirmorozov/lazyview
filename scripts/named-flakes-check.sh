#!/usr/bin/env bash
# The named-flakes gate (issue #374): CI trusts names — in the known-red files, in the
# `grep -q "^test <name> ... ok$"` gates of .github/workflows, in LAZYVIEW_TEST_STRICT values,
# and in the script paths a workflow, script, test comment or doc points a reader at. Nothing
# proved those names exist: a name that refers to nothing silently excuses nothing (a stale
# known-red line), silently refuses nothing (a strict prefix that matches no test), and sends a
# reader to a command that cannot run (#368: three comments pointed at tmp/lvs-suite.sh, an
# untracked scratch script that exists in no clone).
#
#   scripts/named-flakes-check.sh [--root DIR] [--self-test]
#
#     --root DIR    check that tree instead of the current one (the self-test uses a fixture).
#     --self-test   build the fixtures under a temp dir and run this same script over them,
#                   asserting every verdict: a fabricated name fails, a real one passes. CI
#                   runs it in the lint job beside the chaos-gate/ci-cells self-tests, so the
#                   gate cannot regress to trusting a name it cannot see.
#
# What it decides (each failure is a ::error:: with file:line, so the annotation names the
# place to fix):
#
#   1. KNOWN-RED NAMES EXIST IN THE SUITE THEY NAME. Every entry of tests/chaos-known-red.txt,
#      tests/indexes-known-red.txt and tests/integration-known-red.txt (the first token of the
#      line; the by-design and `on <label>` shapes of scripts/chaos-gate.sh parse the same way)
#      must be a #[test]/#[tokio::test] of the suite that file declares reds for: the chaos
#      binary for chaos-known-red, tests/indexes.rs for indexes-known-red, any integration
#      suite for integration-known-red (its step runs `--test '*'`). A name that matches no
#      test is a free pass waiting to excuse a rename: scripts/chaos-gate.sh only notices a
#      stale entry once the step that reads the file has RUN, and a name that never existed is
#      invisible to that check when the suite fails before it or the job is filtered out.
#
#   2. EVERY TEST NAME A WORKFLOW ASSERTS ON EXISTS IN THE SUITE IT RUNS. The literal shapes
#      of .github/workflows/*.yml: grep -q "^test <name> \.\.\. ok$" gates, names after
#      --exact, the tokens of a for <var> in ... list (only when the step's gate matches on
#      "^test $var ...", which is what tells such a list from `for s in pg14 pg15` or the prose
#      of an echo), the tests=(...) arrays the same way, the <binary> <test>
#      pair of the lv_shard_d_proof helper, and the positional/--skip filters passed to
#      scripts/ci-run-binaries.sh and cargo test. The scope is read from the same step (its
#      ci-run-binaries.sh manifest line, its cargo test --test X / --lib / --bins); a step
#      that names its binaries through a variable is checked against every test in the tree.
#      Names carrying a $ are the loop list's job, not the grep's. An invocation is read only
#      where the run block RUNS one: `cargo test` inside a quoted message is prose, and a
#      continued line that begins with a shell command is a new command, not more arguments.
#      A step whose body lives OUTSIDE the workflow is read with its step: a run: block that contains
#      an interpolation is parsed by GitHub as ONE expression with a length cap, so the big bodies are
#      scripts called by a short run: line — every scripts/*.sh whose header carries the
#      `# ci-run-block: <job id>` marker (scripts/ci-shard-d.sh today) goes through this same
#      extractor, so moving a body out of ci.yml costs no name. The self-test proves both sides.
#
#   3. EVERY LAZYVIEW_TEST_STRICT VALUE COVERS SOMETHING. Each comma part of the value is a
#      prefix (tests/common/mod.rs strict_applies); it must prefix at least one test of the
#      step's scope — by test-name OR by the label a scenario prints on skip (the rec_*
#      labels of tests/chaos_recovery.rs: the first string argument of scenario(),
#      scenario_multi(), skip_scenario(), skip_multi(), servers_or_skip() and const TEST). A
#      strict value that matches nothing is the switch lost silently: the step believes it
#      refuses a skip it can never refuse.
#
#   4. EVERY SCRIPT PATH IT NAMES EXISTS. In tests/**, src/**, scripts/**, docs/**, README.md
#      and .github/**: a reader-command into the untracked host scratch — bash/sh/source of
#      tmp/<x>.sh (the #368 shape) — fails; a bare tmp/<x>.sh on a line CI EXECUTES (a
#      non-comment line of .github/** or scripts/**) fails — a comment may still name host
#      tooling (tmp/out/... is how this project records evidence); every scripts/<name> token
#      must exist in scripts/, and every tests/<name>.txt token (the known-red and tier lists
#      CI reads) must exist too. A token with a wildcard or a $ is a pattern or a variable
#      path, not a name. A redirect on a non-comment line CREATES what it names, so a scratch
#      the same file writes is not a dangling read (the self-test fixtures of
#      scripts/guard-mechanical.sh build sandbox scripts with a cat redirect this way) —
#      only that one file is excused: a reader-command naming the same absent path from
#      another file still blocks, and the self-test proves both sides.
#      scripts/chaos-gate.sh keeps the known-red ENTRIES honest at run time;
#      this gate keeps every other name CI leans on honest at lint time, and the ci-cells
#      self-test (build-tests, on the binaries --list) keeps the legs and tiers honest.
#
# Exit: 0 clean, 1 findings (::error:: lines above), 2 broken invocation (unknown option, no
# repo). No cargo, no servers: it reads the checkout only, like the other self-testing gates.
# Locally: scripts/named-flakes-check.sh
set -uo pipefail

GATE="${BASH_SOURCE[0]:-$0}"
nf_root=.
selftest=0

# The CI step scripts that live OUTSIDE the workflow files. A run: block containing an interpolation
# is parsed by GitHub as ONE expression with a length cap (quoted 21000, comments counted), so a big
# step body is a script the step calls with a short run: line — scripts/ci-shard-d.sh, the cells'
# shard-D body, is one. Such a file IS part of that step for this gate, and it says so in its header
# with `# ci-run-block: <job id>`; run_check reads those files with the workflow extractor below, so
# the names their gates assert on are still checked. Scripts/ci-cells.sh discovers them the same way
# (its self-test case 3), and the self-test here proves a marked fixture script is read and an
# unmarked one is not. Run from the root of the checked tree, as the file lists below are.
nf_step_scripts() {
  local f
  for f in scripts/*.sh; do
    [ -f "$f" ] || continue
    head -n 8 "$f" | grep -qE '^# ci-run-block:[[:space:]]+[A-Za-z0-9_-]+' && printf '%s\n' "$f"
  done
  return 0
}

while [ $# -gt 0 ]; do
  case "$1" in
    --root)
      [ $# -ge 2 ] || { echo "named-flakes: --root needs a value" >&2; exit 2; }
      nf_root=$2
      shift 2
      ;;
    --self-test)
      selftest=1
      shift
      ;;
    *)
      echo "named-flakes: unknown argument $1 (see the header of this script)" >&2
      exit 2
      ;;
  esac
done

# ---------------------------------------------------------------------------------------------
# The extractors (all POSIX awk, all streaming line by line; no file is ever loaded whole).
# ---------------------------------------------------------------------------------------------

# Test declarations: <name>\t<file>. An accepted attribute sits on its own line: #[test] or
# #[tokio::test...]. The attribute count is emitted too (an A record): the checker fails closed
# when the extractor has not kept up with a declaration form, so a name CI asserts on can
# never pass merely because the parser failed to see the test. If a new test-attribute style
# ever appears (rstest and friends), extend the attribute regex here and add its case to the
# self-test rather than weakening the count net.
nf_fns_awk='
  function grab_fn(line,   s) {
    if (match(line, /[^A-Za-z0-9_](pub[ \t]+)?(async[ \t]+)?fn[ \t]+[A-Za-z0-9_]+/)) {
      s = substr(line, RSTART, RLENGTH); sub(/.*fn[ \t]+/, "", s); return s
    }
    return ""
  }
  /^[[:space:]]*#\[(tokio::)?test(\(.*\))?\][[:space:]]*$/ { attrs++; pend=1; next }
  pend {
    s = grab_fn(" " $0)
    if (s != "") { print s "\t" FILENAME; pend=0; next }
    if ($0 ~ /^[[:space:]]*\}/) pend=0
  }
  END { printf "A\t%d\n", attrs }
'

# Skip labels: the first string literal of scenario("X" / scenario_multi("X" / skip_scenario("X"
# / skip_multi("X" / servers_or_skip("X", and const TEST: &str = "X". These are the names strict
# mode matches when a scenario skips (tests/common/mod.rs skip_scenario prints SKIP <test>), so
# a strict prefix may legitimately cover a label and no fn. <label>\t<file>.
nf_labels_awk='
  {
    if (match($0, /(scenario_multi|scenario|skip_scenario|skip_multi|servers_or_skip)[[:space:]]*\([[:space:]]*"/)) {
      s = substr($0, RSTART+RLENGTH); q = index(s, "\"")
      if (q > 1) print substr(s, 1, q-1) "\t" FILENAME
    }
    if (match($0, /const[[:space:]]+TEST[[:space:]]*:[[:space:]]*&str[[:space:]]*=[[:space:]]*"/)) {
      s = substr($0, RSTART+RLENGTH); q = index(s, "\"")
      if (q > 1) print substr(s, 1, q-1) "\t" FILENAME
    }
  }
'

# One workflow file -> the records the checks need, tab-separated, one per line:
#   N<TAB><line><TAB><name><TAB><kind><TAB><scope>   a test-name assertion
#       kind name   the exact name (its last ::-segment must be a test of the scope)
#       kind filter a libtest positional/--skip filter (substring semantics)
#       scope: space-separated binary names (the step names its binaries), or empty = unknown
#              (binaries named through a variable -> check against every test in the tree)
#   S<TAB><line><TAB><value><TAB><scope>             a LAZYVIEW_TEST_STRICT value
# A step is a 6-space `- ...` list item; a 2-space `job:` line starts a job. Records are stamped
# with the step's scope when the step ends, so an env: value above the run block and a grep
# below it get the same scope the run line named. Comment lines are not read: they may name
# host tooling and tests of the past. A trailing backslash continues an invocation, a for-list
# or a strict value onto the next physical line.
nf_wf_awk='
  function ltrim(s){ sub(/^[ \t\r]+/, "", s); return s }
  # a test name is an identifier or a ::-path of identifiers: not a number (for n in 1 2 3), not
  # a lone colon (the "result:" of a summary grep), not a fragment (the "otel::" of a filter).
  function is_name(t){ return t ~ /^[A-Za-z_][A-Za-z0-9_]*(::[A-Za-z_][A-Za-z0-9_]*)*$/ }
  # --exact (or a full ::-path) pins one test: check its last segment exactly. Anything else is a
  # libtest substring filter: check only that it still matches at least one test of the scope.
  function kind_for(t){ return (inv_exact || t ~ /::/) ? "name" : "filter" }
  # A copy of the line with every double-quoted run blanked to spaces (same length, so positions
  # still line up). The invocation triggers below read the COMMANDS of a run block, and a run block
  # also carries prose: `echo "::error::every cargo test step must tee its output there"` is a
  # message, not a `cargo test` gate, and reading it as one invents a filter called `step`.
  function spaces(n,   k, t) { t = ""; for (k = 0; k < n; k++) t = t " "; return t }
  function mask_quotes(t,   m) {
    while (match(t, /"[^"]*"/))
      t = substr(t, 1, RSTART - 1) spaces(RLENGTH) substr(t, RSTART + RLENGTH)
    return t
  }
  function add_suite(u){
    if (u == "lazyview") u = "lib"
    if (index(" " step_suites " ", " " u " ") == 0) step_suites = step_suites (step_suites == "" ? "" : " ") u
  }
  # r_scope lets a construct that names its own binary (lv_shard_d_proof) override the step scope.
  function add_record(tag, ln, a, b,   own) {
    nrec++; r_line[nrec] = ln; r_a[nrec] = a; r_b[nrec] = b; r_kind[nrec] = tag
    r_scope[nrec] = (own == "" ? "" : own)
  }
  function flush_step(   i, sc, v, m, j, L) {
    sc = step_unknown ? "" : step_suites
    for (i = 1; i <= nrec; i++)
      if (r_kind[i] == "N") printf "N\t%d\t%s\t%s\t%s\n", r_line[i], r_a[i], r_b[i], (r_scope[i] == "" ? sc : r_scope[i])
      else printf "S\t%d\t%s\t%s\n", r_line[i], r_a[i], sc
    nrec = 0
    for (i = 1; i <= loop_n; i++) {                            # the loops this step judges by name
      v = loop_order[i]
      if (!(v in used_vars)) continue
      m = split(loop_toks[v], L, " ")
      for (j = 1; j <= m; j++) if (L[j] != "") printf "N\t%d\t%s\tname\t%s\n", loop_line[v], L[j], sc
    }
    loop_n = 0; delete loop_toks; delete loop_order; delete loop_line; delete used_vars
    end_inv(); for_state = 0; arr_state = 0
  }
  function end_inv(){ inv_mode = ""; inv_dd = 0; inv_exact = 0; inv_cont = 0 }
  function clean_val(v){ sub(/[ \t]*#.*$/, "", v); gsub(QCLS, "", v); gsub(/\\$/, "", v)
                         gsub(/^[ \t]+|[ \t]+$/, "", v); return v }
  function value_flag(t){
    return (t == "--color" || t == "--format" || t == "--logfile" || t == "--features" || \
            t == "--jobs" || t == "--target" || t == "--profile" || t == "--test" || \
            t == "--package" || t == "--bin")
  }
  # walk the tail of an invocation (everything after `ci-run-binaries.sh <manifest>` / `cargo test`).
  # Before `--`: run-mode bare tokens are binaries, cargo mode reads --test/--lib/--bins and its own
  # positional filters; after `--`: --skip values and bare tokens are libtest filters, and every
  # token after --exact is an exact name. A pipe/redirect/tee ends the invocation.
  function walk(s, ln,   i, n, tt, u) {
    n = split(s, w, /[ \t]+/)
    for (i = 1; i <= n; i++) {
      tt = w[i]
      if (tt == "") continue
      if (tt == "2>&1" || tt == "|" || tt == ">" || tt == "&&" || tt == "||" || tt == "tee") { end_inv(); return }
      if (index(tt, "LAZYVIEW_TEST_STRICT=") == 1) {          # inline env assignment on a run line
        u = clean_val(substr(tt, 22))
        if (u != "" && u !~ /\$/ && u != "1") add_record("S", ln, u, "")
        continue
      }
      if (!inv_dd) {
        if (tt == "--") { inv_dd = 1; continue }
        if (tt ~ /^--?$/) continue
        if (tt == "--test" && inv_mode == "cargo") {
          if (i < n) { u = w[++i]
            if (u ~ /[$]/) step_unknown = 1
            else if (u == "*") add_suite("*")
            else if (is_name(u)) add_suite(u) }
          continue
        }
        if (inv_mode == "cargo" && (tt == "--lib" || tt == "--bins")) { add_suite("lib"); continue }
        if (tt ~ /^-/) { if (value_flag(tt)) i++; continue }
        if (tt ~ /[$]/) { step_unknown = 1; continue }
        if (inv_mode == "run" && is_name(tt)) { add_suite(tt); continue }
        if (inv_mode == "cargo" && is_name(tt)) { add_record("N", ln, tt, kind_for(tt)); continue }
        continue
      }
      if (tt == "--skip") {
        if (i < n) { tt = w[++i]
          if (is_name(tt) && tt !~ /[$]/) add_record("N", ln, tt, kind_for(tt)) }
        continue
      }
      if (tt ~ /^--?$/) continue
      if (value_flag(tt)) { i++; continue }
      if (tt == "--exact") { inv_exact = 1; continue }
      if (tt ~ /^-/) continue
      if (tt ~ /[$]/) continue
      if (!is_name(tt)) continue
      add_record("N", ln, tt, kind_for(tt))
    }
    if (s ~ /\\$/) inv_cont = 1; else end_inv()
  }
  BEGIN { SQ = sprintf("%c", 39); QCLS = "[" SQ sprintf("%c", 34) "]"   # both quote kinds: a name
          #                                        lives inside them (`grep -q "^test $t ..."`)
          inv_cont = 0; for_state = 0; arr_state = 0; nrec = 0; loop_n = 0 }
  # ---- boundaries ---------------------------------------------------------------------------
  /^  [A-Za-z0-9_.-]+:[[:space:]]*$/ { flush_step(); step_suites = ""; step_unknown = 0; next }
  /^      - / { flush_step(); step_suites = ""; step_unknown = 0; next }
  { line = $0; ln = FNR; s = ltrim(line); gsub(QCLS, "", s) }
  s ~ /^#/ { next }
  # which loop variables the by-name gates of this step match on: `grep -q "^test $t \.\.\. ok$"`
  # judges the list of `for t in ...`, and the list of no other loop.
  index(s, "^test ") > 0 {
    r = s
    while (match(r, /\$\{?[A-Za-z_][A-Za-z0-9_]*\}?/)) {
      u = substr(r, RSTART, RLENGTH); r = substr(r, RSTART + RLENGTH)
      gsub(/[$\{\}]/, "", u); used_vars[u] = 1
    }
  }
  # ---- invocation start ---------------------------------------------------------------------
  # The triggers read $0, not s: s has its quotes stripped (a name lives inside them, so the other
  # rules need them gone), and mask_quotes needs to see the quoting to tell a command from prose.
  inv_cont != 1 && mask_quotes($0) ~ /ci-run-binaries\.sh[ \t]+[^ \t]*manifest/ {
    inv_mode = "run"; inv_dd = 0; inv_exact = 0; inv_cont = 0
    tt = s; sub(/.*ci-run-binaries\.sh[ \t]+[^ \t]*manifest[ \t]*/, "", tt)
    walk(tt, ln)
    next
  }
  inv_cont != 1 && mask_quotes($0) ~ /(^|[ \t])cargo[ \t]+test([ \t]|$)/ {
    inv_mode = "cargo"; inv_dd = 0; inv_exact = 0; inv_cont = 0
    tt = s; sub(/^.*cargo[ \t]+test[ \t]*/, "", tt)
    walk(tt, ln)
    next
  }
  # ---- inside an invocation -------------------------------------------------------------------
  # A continuation line is arguments, until the line itself says otherwise: a run block may put a
  # new command after a backslash (`cmd \` then `echo ...`), and an echo is never an argument.
  inv_mode != "" && inv_cont == 1 && mask_quotes($0) !~ /^[ \t]*(echo|printf|for|while|until|if|then|else|elif|fi|do|done|case|esac|grep|exit|return|set|local|export|mkdir|cd|source|bash|sh|curl|make|cargo)([ \t]|$)/ {
    inv_cont = 0; walk(s, ln); next
  }
  inv_mode != "" { end_inv() }                                # it did not continue: read the line itself
  # ---- for <var> in a b c ...; do ---------------------------------------------------------------
  # The list is a set of test names only when the loop variable is what a `^test $var` grep of
  # this step matches on: `for n in 1 2 3`, `for s in pg14 pg15` and the prose of an echo string
  # ("... for real in a job that has its subject ...") are all `for ... in` too, and only the grep
  # says which loop is a by-name gate. So the tokens wait for that verdict until the step ends.
  for_state == 0 && match(s, /(^|[ \t])for[ \t]+[A-Za-z_][A-Za-z0-9_]*[ \t]+in([ \t]|$)/) {
    head = substr(s, RSTART, RLENGTH); sub(/^[ \t]+/, "", head)
    sub(/^for[ \t]+/, "", head); sub(/[ \t]+in([ \t].*)?$/, "", head)
    rest = substr(s, RSTART + RLENGTH)
    for_var = head
    if (!(head in loop_toks)) { loop_n++; loop_order[loop_n] = head
                                loop_toks[head] = ""; loop_line[head] = ln }
    if (rest ~ /;/) for_state = 0; else for_state = (s ~ /\\$/) ? 1 : 0
    gsub(/;.*/, "", rest)
    n = split(rest, a, /[ \t]+/)
    for (i = 1; i <= n; i++) { u = a[i]
      if (u == "" || u ~ /[$]/) continue
      if (is_name(u)) loop_toks[head] = loop_toks[head] (loop_toks[head] == "" ? "" : " ") u
    }
    next
  }
  for_state == 1 {
    rest = s
    if (rest ~ /;[ \t]*do/ || rest ~ /^do([ \t]|$)/) for_state = 0
    gsub(/;.*/, "", rest)
    n = split(rest, a, /[ \t]+/)
    for (i = 1; i <= n; i++) { u = a[i]
      if (u == "" || u ~ /[$]/) continue
      if (is_name(u)) loop_toks[for_var] = loop_toks[for_var] (loop_toks[for_var] == "" ? "" : " ") u
    }
    if (s !~ /\\$/) for_state = 0
    next
  }
  # ---- tests=( a b c ) ------------------------------------------------------------------------
  arr_state == 0 && match(s, /tests=\(/) {
    rest = s; sub(/^.*tests=\(/, "", rest)
    if (index(rest, ")") > 0) { sub(/\).*/, "", rest); arr_state = 0 } else arr_state = 1
    n = split(rest, a, /[ \t]+/)
    for (i = 1; i <= n; i++) { u = a[i]
      if (u == "" || u ~ /[$]/) continue
      if (is_name(u)) add_record("N", ln, u, "name")
    }
    next
  }
  arr_state == 1 {
    rest = s
    if (index(rest, ")") > 0) { sub(/\).*/, "", rest); arr_state = 0 }
    n = split(rest, a, /[ \t]+/)
    for (i = 1; i <= n; i++) { u = a[i]
      if (u == "" || u ~ /[$]/) continue
      if (is_name(u)) add_record("N", ln, u, "name")
    }
    next
  }
  # ---- lv_shard_d_proof <binary> <test>: the helper names its own binary, so that is the scope ----
  match(s, /lv_shard_d_proof[ \t]+[A-Za-z0-9_]+[ \t]+[A-Za-z0-9_]+/) {
    tt = substr(s, RSTART, RLENGTH); sub(/lv_shard_d_proof[ \t]+/, "", tt)
    split(tt, ab, /[ \t]+/)
    if (ab[1] != "shard_d_proof") add_record("N", ln, ab[2], "name", ab[1])
    next
  }
  # ---- grep -q "^test NAME \.\.\. ok -------------------------------------------------------------
  match(s, /(^|[ \t])\^test [A-Za-z0-9_:]+([ \t]|$)/) {
    tt = substr(s, RSTART, RLENGTH); sub(/.*\^test /, "", tt); sub(/[ \t]+$/, "", tt)
    if (tt != "result" && tt !~ /[$]/ && is_name(tt))
      add_record("N", ln, tt, "name")
    next
  }
  # ---- LAZYVIEW_TEST_STRICT ---------------------------------------------------------------------
  match(s, /LAZYVIEW_TEST_STRICT[ \t]*[:=][ \t]*/) {
    v = substr(s, RSTART + RLENGTH)
    v = clean_val(v)
    if (v != "" && v !~ /\$/ && v !~ /^\$\{\{/) add_record("S", ln, v, "")
    next
  }
  END { flush_step() }
'

# Known-red entries: <file>\t<line>\t<name> — the first token of every content line (the shape
# scripts/chaos-gate.sh reads: name, optional by-design, optional #issue, optional on <label>).
nf_known_red_awk='
  { s = $0; sub(/^[ \t]+/, "", s)
    if (s == "" || s ~ /^#/) next
    split(s, a, /[ \t]+/)
    printf "%s\t%s\t%s\n", FILENAME, FNR, a[1] }
'

# Reference scan over the scanned files. The two list files that precede them (existing scripts/
# paths, existing tests/*.txt paths) are matched by FILENAME, so an empty list cannot shift the
# others. Emits <file>\t<line>\t<kind>\t<token>\t<status>:
#   bash_tmp  missing  an executable reader-command into tmp/ (bash|sh|source ... tmp/x.sh), any file
#   tmp_exec  missing  a bare tmp/x.sh on a line CI EXECUTES (non-comment line of .github/**/scripts/**)
#   script    ok|missing   a scripts/<name> token
#   txtlist   ok|missing   a tests/<name>.txt token
nf_refs_awk='
  function ltrim(s){ sub(/^[ \t\r]+/, "", s); return s }
  function flushbuf(   i, st) {                     # per-file: a name this file CREATED is not dangling
    for (i = 1; i <= nb; i++) {
      st = buf_status[i]
      if (st == "missing" && (buf_kind[i] == "script" || buf_kind[i] == "txtlist") && (buf_tok[i] in created)) st = "ok"
      printf "%s\t%s\t%s\t%s\t%s\n", prev, buf_line[i], buf_kind[i], buf_tok[i], st
    }
    nb = 0
    split("", buf_line); split("", buf_kind); split("", buf_tok); split("", buf_status); split("", created)
  }
  BEGIN { SQ = sprintf("%c", 39); BT = sprintf("%c", 96)          # the quote and code-span marks
          PC   = "[-A-Za-z0-9_.]"                                  # what a repo path is made of:
                                                                   # no space, no quote (any kind,
                                                                   # curly ones included), no paren
          PCLS = "[.,:;!?()" SQ BT "]+"                            # trailing prose punctuation
          RE_BASH = "(^|[^A-Za-z0-9_./-])(bash|sh|source)[ \\t]+\\.?/?tmp/" PC "*\\.sh"
          RE_EXEC = "(^|[^A-Za-z0-9_./-])tmp/" PC "*\\.sh"
          RE_SCR  = "(^|[^A-Za-z0-9_./-])scripts/" PC "*"
          RE_TXT  = "(^|[^A-Za-z0-9_./-])tests/" PC "*\\.txt"
          RE_WSCR = ">+[ \\t]*[^ \\t]*scripts/" PC "*"             # a redirect target writing the
          RE_WTXT = ">+[ \\t]*[^ \\t]*tests/" PC "*\\.txt" }        # file, not reading it
  FILENAME == list_scripts { have_script[$0] = 1; next }
  FILENAME == list_txt     { have_txt[$0] = 1; next }
  /\.(png|jpg|jpeg|gif|ico|gz|tgz|zip|jar|woff2?|pdf|lock)$/ { next }
  FILENAME != prev { flushbuf(); prev = FILENAME }
  {
    c = $0
    s = ltrim($0)
    is_exec = (substr(FILENAME, 1, 8) == ".github/" || substr(FILENAME, 1, 8) == "scripts/") && s !~ /^#/
    if (is_exec) {                       # what a file creates itself it may name: the redirect
      rest = c                           # target of a non-comment line (a self-test sandbox
      while (match(rest, RE_WSCR)) {     # fixture writes its scripts this way, #681)
        w = substr(rest, RSTART, RLENGTH); rest = substr(rest, RSTART + RLENGTH)
        sub(/^>+[ \t]*/, "", w); sub(/^.*scripts\//, "", w); sub(PCLS "$", "", w)
        if (w != "" && w !~ /[*?$\[{<>\/]/) created["scripts/" w] = 1
      }
      rest = c
      while (match(rest, RE_WTXT)) {
        w = substr(rest, RSTART, RLENGTH); rest = substr(rest, RSTART + RLENGTH)
        sub(/^>+[ \t]*/, "", w); sub(/^.*tests\//, "", w); sub(PCLS "$", "", w)
        if (w != "" && w !~ /[*?$\[{<>\/]/) created["tests/" w] = 1
      }
    }
    if (match(c, RE_BASH)) {
      tt = substr(c, RSTART, RLENGTH); sub(/^[^a-z]/, "", tt)
      buf_line[++nb] = FNR; buf_kind[nb] = "bash_tmp"; buf_tok[nb] = tt; buf_status[nb] = "missing"
    }
    if (is_exec && match(c, RE_EXEC)) {
      tt = substr(c, RSTART, RLENGTH); sub(/^[^t]/, "", tt)
      buf_line[++nb] = FNR; buf_kind[nb] = "tmp_exec"; buf_tok[nb] = tt; buf_status[nb] = "missing"
    }
    rest = c
    while (match(rest, RE_SCR)) {
      tt = substr(rest, RSTART, RLENGTH); tail = substr(rest, RSTART + RLENGTH, 1)
      rest = substr(rest, RSTART + RLENGTH)
      sub(/^[^a-zA-Z]/, "", tt); sub(/^scripts\//, "", tt)
      sub(PCLS "$", "", tt)
      # A `*?$[{<>` anywhere in it, or a path separator left in what the prefix regex matched, says
      # this was a glob, an expansion or prose, not the name of a file. scripts/ has no
      # subdirectories today (scripts/ci-bins/ is a data dir the manifest names, not a script dir),
      # so a separator here is never a real path; if one is ever added, this line is where to say so.
      if (tt == "" || tt ~ /[*?$\[{<>\/]/ || tail ~ /[*?$\[{<>\/]/) continue
      buf_line[++nb] = FNR; buf_kind[nb] = "script"; buf_tok[nb] = "scripts/" tt
      buf_status[nb] = (("scripts/" tt) in have_script) ? "ok" : "missing"
    }
    rest = c
    while (match(rest, RE_TXT)) {
      tt = substr(rest, RSTART, RLENGTH); tail = substr(rest, RSTART + RLENGTH, 1)
      rest = substr(rest, RSTART + RLENGTH)
      sub(/^[^a-zA-Z]/, "", tt); sub(/^tests\//, "", tt)
      sub(PCLS "$", "", tt)
      if (tt == "" || tt ~ /[*?$\[{<>\/]/ || tail ~ /[*?$\[{<>\/]/) continue
      buf_line[++nb] = FNR; buf_kind[nb] = "txtlist"; buf_tok[nb] = "tests/" tt
      buf_status[nb] = (("tests/" tt) in have_txt) ? "ok" : "missing"
    }
  }
  END { flushbuf() }
'

# ---------------------------------------------------------------------------------------------
# The check itself.
# ---------------------------------------------------------------------------------------------
run_check() {
  (
    cd "$nf_root" 2>/dev/null || { echo "named-flakes: no repo at ${nf_root}" >&2; exit 2; }
    [ -d tests ] || { echo "named-flakes: ${nf_root} is not a lazyview checkout (no tests/)" >&2; exit 2; }

    work=$(mktemp -d "${TMPDIR:-/tmp}/named-flakes.XXXXXX")
    trap 'rm -rf "$work"' EXIT

    # ---- the file sets -------------------------------------------------------------------------
    # A checkout, not merely a directory inside one: the self-test fixture has no .git at all and
    # must be read by the find branch, never by git ls-files of some enclosing repo.
    if [ -d .git ] || [ -f .git ]; then
      git ls-files -- tests src                          >"$work/fn_files"
      git ls-files -- tests src scripts docs README.md .github >"$work/scan_files"
      git ls-files -- scripts                            >"$work/scripts_have"
      git ls-files -- tests                              | grep -E '^tests/[^/]+\.txt$' >"$work/txt_have" || true
      git ls-files -- .github/workflows                  | grep -E '\.ya?ml$'            >"$work/wf_files" || true
    else
      find tests src -type f -name '*.rs' 2>/dev/null | sort >"$work/fn_files"
      { find tests src scripts docs .github -type f 2>/dev/null; [ -f README.md ] && echo README.md; } \
        | sort >"$work/scan_files"
      find scripts -type f 2>/dev/null | sort >"$work/scripts_have"
      find tests -maxdepth 1 -type f -name '*.txt' 2>/dev/null | sort >"$work/txt_have"
      find .github/workflows -type f \( -name '*.yml' -o -name '*.yaml' \) 2>/dev/null | sort >"$work/wf_files"
    fi
    # The step bodies that moved OUT of the workflow files are read as part of their step (see
    # nf_step_scripts): for them the workflow's run: line is only a call, so every name this gate
    # checks — by-name gates, --exact/--skip filters, the lv_shard_d_proof pair, strict values — sits
    # in the script now. Appended after the file lists, so the order is workflows then step scripts.
    nf_step_scripts >>"$work/wf_files"

    # ---- the name and label sets ---------------------------------------------------------------
    grep -E '\.rs$' "$work/fn_files" >"$work/rust_files" || true
    if [ -s "$work/rust_files" ]; then
      awk "$nf_fns_awk" $(cat "$work/rust_files") >"$work/fns_raw"
    else
      : >"$work/fns_raw"
    fi
    attrs=$(awk -F'\t' '$1 == "A" { s += $2 } END { print s+0 }' "$work/fns_raw")
    awk -F'\t' '$1 != "A"' "$work/fns_raw" >"$work/fns"
    fn_count=$(grep -c . "$work/fns" || true)

    grep -E '^tests/.*\.rs$' "$work/fn_files" >"$work/test_rust" || true
    if [ -s "$work/test_rust" ]; then
      awk "$nf_labels_awk" $(cat "$work/test_rust") >"$work/labels"
    else
      : >"$work/labels"
    fi

    if [ "$attrs" -ne "$fn_count" ]; then
      # The fail-closed net (the chaos-gate #392 lesson): the gate will not call a tree clean on
      # a view of the declarations it knows is incomplete. A mismatch means a #[test]-shaped
      # declaration the extractor could not pair with an fn — extend nf_fns_awk and add the
      # declaration form to the self-test.
      echo "::error title=named-flakes::the test extractor counted ${attrs} test attributes but found ${fn_count} declarations: an unpaired declaration form (extend nf_fns_awk and the self-test)"
      exit 1
    fi

    # scope_files <scope> <fns|all> -> path of a one-name-per-line set for that scope.
    # scope: "" (every test in the tree), "*": every integration suite, "<bin> [<bin>...]": that
    # binary's own files plus tests/common, which every integration binary compiles in; lib -> src.
    # all = test names plus the skip labels a strict prefix may cover.
    scope_files() {
      local key=$1 what=$2 out src
      out="$work/scope-$(printf '%s' "$key|$what" | tr -c 'A-Za-z0-9._-' '_')"
      if [ ! -f "$out" ]; then
        src="$work/fns"
        [ "$what" = all ] && src="$work/fns $work/labels"
        awk -v scopes="$key" -F'\t' '
          BEGIN { n = split(scopes, S, " "); for (i = 1; i <= n; i++) if (S[i] != "") want[S[i]] = 1 }
          { f = $2; keep = 0
            if (n == 0) keep = 1                                # unknown scope: every test in the tree
            for (s in want) {
              if (s == "*") { if (f ~ /^tests\//) keep = 1; continue }
              if (s == "lib") { if (f ~ /^src\//) keep = 1; continue }
              if (f == "tests/" s ".rs" || index(f, "tests/" s "/") == 1 || index(f, "tests/common/") == 1) keep = 1
            }
            if (keep) print $1 }
        ' $src >"$out"
      fi
      echo "$out"
    }
    has_exact()     { awk -F'\t' -v n="$2" '$1 == n { f = 1 } END { exit !f }' "$1"; }
    has_prefix()    { awk -F'\t' -v p="$2" 'index($1, p) == 1 { f = 1 } END { exit !f }' "$1"; }
    has_substring() { awk -F'\t' -v p="$2" 'index($1, p) > 0 { f = 1 } END { exit !f }' "$1"; }

    bad=0
    n_names=0 n_kr=0 n_strict=0 n_refs=0
    err() { echo "::error title=named-flakes::${1}:${2}: ${3}"; bad=$((bad + 1)); }
    scope_desc() { case ${1:-} in
        "") echo "the tree" ;;
        "*") echo "any integration suite" ;;
        "lib") echo "the library unit tests" ;;
        *) echo "the binary [$1]" ;;
      esac; }

    # ---- 1. known-red entries --------------------------------------------------------------------
    for spec in "tests/chaos-known-red.txt chaos" "tests/indexes-known-red.txt indexes" "tests/integration-known-red.txt *"; do
      f=${spec%% *}
      sc=${spec##* }
      [ -f "$f" ] || continue
      while IFS=$'\t' read -r file line name; do
        [ -n "${name:-}" ] || continue
        n_kr=$((n_kr + 1))
        last=${name##*::}
        if ! has_exact "$(scope_files "$sc" fns)" "$last"; then
          err "$file" "$line" "known-red entry ${name} names no test: no #[test] fn ${last} in $(scope_desc "$sc") — scripts/chaos-gate.sh cannot retire what never existed, and the step that reads this file only notices a stale entry once it has run: fix the name or delete the line"
        fi
      done < <(awk "$nf_known_red_awk" "$f")
    done

    # ---- 2 and 3. the workflow assertions ----------------------------------------------------------
    while IFS= read -r wf; do
      [ -n "$wf" ] && [ -f "$wf" ] || continue
      awk "$nf_wf_awk" "$wf" >"$work/wf.out"
      while IFS=$'\t' read -r tag line a b sc; do
        case "$tag" in
          N)
            n_names=$((n_names + 1))
            last=${a##*::}
            set_path=$(scope_files "$sc" fns)
            if [ "$b" = filter ]; then
              has_substring "$set_path" "$a" || \
                err "$wf" "$line" "test filter ${a} matches no test in $(scope_desc "$sc"): the run filters itself down to nothing (a rename? fix or delete the filter)"
            else
              has_exact "$set_path" "$last" || \
                err "$wf" "$line" "asserted test name ${a} does not exist in $(scope_desc "$sc"): no #[test] fn ${last} there (a rename or a fabricated name: the grep/--exact gate could never match it)"
            fi
            ;;
          S)
            n_strict=$((n_strict + 1))
            set_path=$(scope_files "$sc" all)
            IFS=, read -ra parts <<<"$a" || true
            for p in ${parts[@]+"${parts[@]}"}; do
              p=${p//[[:space:]]/}
              [ -n "$p" ] || continue
              [ "$p" = 1 ] && continue                          # strict=1 covers every test
              has_prefix "$set_path" "$p" || \
                err "$wf" "$line" "LAZYVIEW_TEST_STRICT=${a}: prefix ${p} covers no test in $(scope_desc "$sc"): the strict switch refuses a skip that can never print (a lost or renamed name)"
            done
            ;;
        esac
      done <"$work/wf.out"
    done <"$work/wf_files"

    # ---- 4. named commands and script paths --------------------------------------------------------
    if [ -s "$work/scan_files" ]; then
      awk -v list_scripts="$work/scripts_have" -v list_txt="$work/txt_have" \
        "$nf_refs_awk" "$work/scripts_have" "$work/txt_have" $(cat "$work/scan_files") >"$work/refs"
    else
      : >"$work/refs"
    fi
    while IFS=$'\t' read -r file line kind tok status; do
      [ -n "${file:-}" ] || continue
      case "$kind" in
        script|txtlist)
          [ "$status" = ok ] && continue
          n_refs=$((n_refs + 1))
          if [ "$kind" = script ]; then
            err "$file" "$line" "named command ${tok} does not exist in the repo (scripts/ has no such file): fix the name or ship the script"
          else
            err "$file" "$line" "named list ${tok} does not exist in the repo: the gate or runner that reads it would fail — fix the name"
          fi
          ;;
        bash_tmp)
          n_refs=$((n_refs + 1))
          err "$file" "$line" "a reader-command runs the untracked scratch script ${tok}: no clone has it (the #368 class) — name the real command under scripts/ instead"
          ;;
        tmp_exec)
          n_refs=$((n_refs + 1))
          err "$file" "$line" "an executed line invokes the untracked scratch script ${tok}: no CI checkout has it — ship it under scripts/ or drop the invocation"
          ;;
      esac
    done <"$work/refs"

    # ---- the verdict -------------------------------------------------------------------------------
    plural() { if [ "$1" -eq 1 ]; then printf '%s' "$2"; else printf '%s' "$3"; fi; }   # singular/plural
    report=("### Named-flakes check: ${n_names} $(plural "$n_names" asserted\ name asserted\ names), \
${n_kr} $(plural "$n_kr" known-red\ entry known-red\ entries), \
${n_strict} $(plural "$n_strict" strict\ switch strict\ switches), \
${n_refs} $(plural "$n_refs" broken\ reference broken\ references), ${bad} $(plural "$bad" finding findings)")
    if [ "$bad" -eq 0 ]; then
      report+=("")
      report+=("> Every name CI trusts (known-red entries, by-name gates, strict switches, script paths) exists at this head: this step is green because the names check out, not because nobody looked.")
    fi
    printf '%s\n' "${report[@]}"
    if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
      printf '%s\n' "${report[@]}" >>"$GITHUB_STEP_SUMMARY"
    fi
    exit "$((bad > 0))"
  )
}

# ---------------------------------------------------------------------------------------------
# --self-test: the checker checks its own eyes. A fixture repo under a temp dir, then this same
# script over it: the green fixture must pass, and every fabricated name (#374's acceptance
# cases first) must fail with a ::error:: naming the file and the name. No cargo, no servers.
# ---------------------------------------------------------------------------------------------
if [ "$selftest" -eq 1 ]; then
  unset GITHUB_STEP_SUMMARY
  work=$(mktemp -d "${TMPDIR:-/tmp}/named-flakes-selftest.XXXXXX")
  trap 'rm -rf "$work"' EXIT
  repo="$work/repo"

  # The scratch paths the fixtures put in front of the gate. They are assembled from pieces here
  # because this script is itself scanned by the rule they exercise: a gate that spelled its own
  # defect shape out in its source would fail the very check it implements, and the way to keep the
  # fixture readable is to build the string once (the same reason ci-cells.sh keeps apostrophes out
  # of its single-quoted map). `${SFX}` is what the scanner sees: no `.sh` follows the path, so the
  # rule does not fire, and what the fixture writes is the shape the rule must reject.
  SFX=.sh
  SCRATCH_RUN="bash tmp/lvs-suite${SFX}"       # the #368 shape: a reader-command into the host scratch
  SCRATCH_EXEC="tmp/phantom_runner${SFX}"      # an executed line invoking a script no clone has
  SCRATCH_DOC="tmp/bench-report${SFX}"         # prose naming host tooling: allowed, and proven so
  FIX_SCRIPT="nf-fixture${SFX}"                # a scripts/ name only this fixture ships
  FIX_HELPER="nf-helper${SFX}"                 # a scratch a fixture WRITES and runs in one file
  FIX_STEP="nf-step-script${SFX}"              # a CI step body that lives outside the workflow
  CI_BLOCK_MARKER="# ci-run-block:"             # the header marker nf_step_scripts discovers by
                                               # (assembled here for the same reason as the names
                                               # above: a marker at column 0 of this file would make
                                               # this gate a step script of its own)
  NO_TOOL="no_such_tool${SFX}"                 # the three names below are the fixtures' SUBJECTS:
  NO_LIST="no-such-list.txt"                   # files that must NOT exist, so they are never spelled
                                               # whole in this file. This script is itself scanned by
                                               # the rule they exercise, and a gate that wrote out its
                                               # own defect shape in full would fail the very check it
                                               # implements (the same reason ci-cells.sh keeps
                                               # apostrophes out of its single-quoted map). grep the
                                               # variable, not the literal, to find a fixture.

  fresh_repo() {
    rm -rf "$repo"
    mkdir -p "$repo/tests/common" "$repo/tests/regressions" "$repo/src/widget" \
             "$repo/.github/workflows" "$repo/docs" "$repo/scripts"

    cat >"$repo/tests/chaos.rs" <<'EOF'
mod common;
#[test]
fn chaos_alpha_runs_end_to_end() {
    let x = scenario("rec_gamma_label", |ctx| async move { Ok(()) });
}
#[test]
fn chaos_beta_flaky_case() {}
EOF
    cat >"$repo/tests/indexes.rs" <<'EOF'
#[tokio::test]
async fn idx_delta_declares() {}
EOF
    cat >"$repo/tests/targets.rs" <<'EOF'
#[test]
fn targets_epsilon_fans_out() {}
#[test]
fn targets_pg_zeta_on_the_other_side() {}
EOF
    cat >"$repo/tests/soak.rs" <<'EOF'
#[test]
fn soak_zeta_smoke() {}
EOF
    cat >"$repo/tests/common/mod.rs" <<'EOF'
#[test]
fn common_eta_helper() {}
EOF
    cat >"$repo/tests/regressions/pinned.rs" <<'EOF'
#[test]
fn reg_theta_pinned_seed() {}
EOF
    cat >"$repo/src/widget/mod.rs" <<'EOF'
#[cfg(test)]
mod tests;
EOF
    cat >"$repo/src/widget/tests.rs" <<'EOF'
#[test]
fn widget_theta_lib_case() {}
#[tokio::test(flavor = "multi_thread")]
async fn widget_iota_async_case() {}
EOF
    cat >"$repo/tests/chaos-known-red.txt" <<'EOF'
# the fixture list
chaos_beta_flaky_case #214
EOF
    cat >"$repo/tests/indexes-known-red.txt" <<'EOF'
idx_delta_declares by-design #278
EOF
    cat >"$repo/tests/integration-known-red.txt" <<'EOF'
targets_epsilon_fans_out #333
pinned::reg_theta_pinned_seed #334 on mysql group shard B
EOF
    cat >"$repo/tests/slow-tier.txt" <<'EOF'
# <suite> <test> seconds
chaos chaos_alpha_runs_end_to_end  # 99.9
EOF
    cat >"$repo/scripts/${FIX_SCRIPT}" <<'EOF'
#!/usr/bin/env bash
true
EOF
    cat >"$repo/scripts/ci-run-binaries.sh" <<'EOF'
#!/usr/bin/env bash
true
EOF
    cat >"$repo/scripts/chaos-gate.sh" <<'EOF'
#!/usr/bin/env bash
true
EOF
    { printf '%s\n' "Run \`scripts/${FIX_SCRIPT}\` and read tests/slow-tier.txt for the tier list."
      printf '%s\n' 'The gate itself is scripts/chaos-gate.sh; the scratch scripts of the shared'
      printf '%s\n' "bench box (${SCRATCH_DOC}) are host environment, not commands to run from a clone."
    } >"$repo/docs/fixture.md"

    cat >"$repo/.github/workflows/ci.yml" <<'EOF'
on: push
jobs:
  cells:
    steps:
      - name: chaos steps
        env:
          LAZYVIEW_TEST_STRICT: "chaos_"
        run: |
          scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv chaos -- --test-threads=1 --color never chaos_ 2>&1 | tee chaos.log
          scripts/chaos-gate.sh --status 0 --label mysql84 chaos.log tests/chaos-known-red.txt
          grep -q "^test chaos_alpha_runs_end_to_end \.\.\. ok$" chaos.log || exit 1
      - name: the lib legs
        env:
          LAZYVIEW_TEST_STRICT: "1"
        run: |
          scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --exact \
            widget_theta_lib_case widget_iota_async_case 2>&1 | tee lib.log
      - name: integration steps
        run: |
          cargo test --locked --test '*' -- --color never --skip chaos_ 2>&1 | tee it.log
          tests=(targets_epsilon_fans_out soak_zeta_smoke)
          for t in "${tests[@]}"; do
            grep -q "^test ${t} \.\.\. ok$" it.log || exit 1
          done
          lv_shard_d_proof chaos chaos_beta_flaky_case "$LV_FILTER" "$run"
  nightly:
    env:
      LAZYVIEW_TEST_STRICT: "widget_"
    steps:
      - name: scale check
        run: |
          cargo test --locked --release --lib -- --exact --nocapture widget_theta_lib_case 2>&1 | tee s.log
EOF
    # A CI step body that lives OUTSIDE the workflow files: the shape GitHub's expression-length cap
    # forces (a run: block that interpolates is one expression, capped, so the big bodies are scripts
    # the step calls — ci.yml's shard-D step is one). Everything the gate reads out of a run block is
    # here instead of in ci.yml: the binary it runs, a by-name gate, an lv_shard_d_proof pair. Every
    # name is real, so the green fixture stays green with this file present — and the marker line is
    # assembled from ${CI_BLOCK_MARKER} so this gate's own source is not discovered as a step script.
    { printf '%s\n' '#!/usr/bin/env bash' \
        "${CI_BLOCK_MARKER} cells \"fixture step\"" \
        'scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv chaos -- --test-threads=1 --color never 2>&1 | tee c.log' \
        'grep -q "^test chaos_alpha_runs_end_to_end \.\.\. ok$" c.log || exit 1' \
        'lv_shard_d_proof chaos chaos_beta_flaky_case "$LV_FILTER" "$run"' \
      >"$repo/scripts/${FIX_STEP}"; }
  }

  n_pass=0
  n_fail=0
  # expect <name> <expected-rc> <must-contain...>   (a leading ! marks forbidden text).
  # Runs the checker over $repo as CI does; the mutations are applied by the caller.
  expect() {
    local name=$1 want_rc=$2; shift 2
    local -a wants=("$@")
    local out rc want neg hay
    out=$(bash "$GATE" --root "$repo" 2>&1); rc=$?
    if [ "$rc" -ne "$want_rc" ]; then
      echo "FAIL  $name: exit $rc, wanted $want_rc"; echo "----"; echo "$out"; echo "----"
      n_fail=$((n_fail + 1)); return
    fi
    for want in "${wants[@]}"; do
      neg=0; hay="$want"
      case "$want" in '!'*) neg=1; hay=${want#!} ;; esac
      if [ "$neg" -eq 1 ]; then
        if printf '%s\n' "$out" | grep -qF -- "$hay"; then
          echo "FAIL  $name: must NOT contain: $hay"; n_fail=$((n_fail + 1)); return
        fi
      else
        if ! printf '%s\n' "$out" | grep -qF -- "$hay"; then
          echo "FAIL  $name: missing: $hay"; echo "----"; echo "$out"; echo "----"
          n_fail=$((n_fail + 1)); return
        fi
      fi
    done
    echo "ok    $name"; n_pass=$((n_pass + 1))
  }

  # The green fixture: every name real, so nothing blocks (#374 acceptance: it must pass on a
  # tree whose names all exist — origin/main unchanged is exactly this shape).
  fresh_repo
  expect "green fixture: every name exists, nothing blocks" 0 \
    "0 findings" \
    "Every name CI trusts" \
    "!::error"

  # Acceptance case 1 of #374: a synthetic known-red entry that names nothing fails the gate.
  fresh_repo
  printf '%s\n' 'chaos_tgt_no_such_test #999 placeholder' >>"$repo/tests/integration-known-red.txt"
  expect "fabricated known-red entry blocks" 1 \
    "chaos_tgt_no_such_test" \
    "tests/integration-known-red.txt" \
    "::error title=named-flakes::"

  # A stale-by-typo chaos entry (a rename survivor): the name matches no test of the chaos suite.
  fresh_repo
  printf '%s\n' 'chaos_bettta_flaky_case #214' >>"$repo/tests/chaos-known-red.txt"
  expect "typo in a chaos known-red entry blocks" 1 "chaos_bettta_flaky_case"

  # A real name passes (the same file, one line longer than the green fixture).
  fresh_repo
  printf '%s\n' 'targets_pg_zeta_on_the_other_side #335' >>"$repo/tests/integration-known-red.txt"
  expect "a real entry passes" 0 "0 findings" "!::error"

  # The two shapes that must NOT invent work (both are real in ci.yml, and each of them did once):
  # a `for ... in` list only names tests when a `^test $var` gate matches on that variable, and a
  # `cargo test` inside an echo string is prose, not an invocation.
  fresh_repo
  printf '%s\n' '      - name: flavor banner' '        run: |' \
    '          for s in zetaflavornotatest anotherflavornotatest; do' \
    '            echo "$s: $(docker compose ps -q "$s")"' \
    '          done' \
    '          echo "::error::no test log: every cargo test zetaprosenotatest must tee its output there"' \
    >>"$repo/.github/workflows/ci.yml"
  expect "a flavor list and echo prose invent no gate" 0 \
    "0 findings" "!zetaprosenotatest" "!zetaflavornotatest"

  # Acceptance case 2 of #374: the #368 class — a reader-command into tmp/ in a test comment.
  fresh_repo
  printf '%s\n' "// run it with: ${SCRATCH_RUN} all" >>"$repo/tests/chaos.rs"
  expect "bash tmp/... in a tracked test comment blocks" 1 \
    "$SCRATCH_RUN" \
    "tests/chaos.rs" \
    "::error title=named-flakes::"

  # An executed line invoking tmp/ blocks.
  fresh_repo
  printf '%s\n' "          ${SCRATCH_EXEC} --all" >>"$repo/.github/workflows/ci.yml"
  expect "an executed tmp/ script blocks" 1 "$SCRATCH_EXEC"

  # A comment naming host tooling does not (the green fixture names it in docs/fixture.md).
  fresh_repo
  expect "comments may name host scratch" 0 "!$SCRATCH_DOC"

  # A workflow gate that greps a name no suite has.
  fresh_repo
  cat >>"$repo/.github/workflows/ci.yml" <<'EOF'
  extra:
    steps:
      - name: bad by name gate
        run: |
          grep -q "^test phantom_gate_case \.\.\. ok$" it.log || exit 1
EOF
  expect "a by name gate asserting a phantom test blocks" 1 "phantom_gate_case"

  # A strict value that covers nothing: the switch lost silently.
  fresh_repo
  cat >>"$repo/.github/workflows/ci.yml" <<'EOF'
  more:
    steps:
      - name: lost strict switch
        env:
          LAZYVIEW_TEST_STRICT: "phantom_strict_"
        run: |
          scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv soak -- --color never 2>&1 | tee s.log
EOF
  expect "a strict prefix that covers no test blocks" 1 "phantom_strict_"

  # A strict prefix that covers a scenario LABEL passes (the rec_* shape of chaos_recovery).
  fresh_repo
  cat >>"$repo/.github/workflows/ci.yml" <<'EOF'
  labels:
    steps:
      - name: recovery kills
        env:
          LAZYVIEW_TEST_STRICT: "rec_"
        run: |
          scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv chaos -- --color never 2>&1 | tee r.log
EOF
  expect "a strict prefix over scenario labels passes" 0 "0 findings" "!::error"

  # An --exact name that does not exist in the suite the step runs.
  fresh_repo
  sed -i 's/widget_theta_lib_case widget_iota_async_case/widget_phantom_exact_case widget_iota_async_case/' \
    "$repo/.github/workflows/ci.yml"
  expect "a phantom --exact name blocks" 1 "widget_phantom_exact_case"

  # A CI step script (the shape GitHub's expression-length cap forces, see nf_step_scripts): its
  # by-name gate and its lv_shard_d_proof pair are its step's assertions, so a real name passes...
  fresh_repo
  expect "a step script's gates are read as its step's" 0 "0 findings" "!::error"

  # ...a name no suite has, asserted only in that script, blocks (this is the ci.yml shard-D body's
  # shape: move it out of the workflow and the gate must still see the names it judges).
  fresh_repo
  sed -i 's/chaos_alpha_runs_end_to_end/phantom_script_case/' "$repo/scripts/${FIX_STEP}"
  expect "a phantom by-name gate inside a step script blocks" 1 \
    "phantom_script_case" "scripts/${FIX_STEP}"

  # And the marker is what wires it: the same phantom name in an UNMARKED script is ordinary shell,
  # which the workflow extractor does not read. Rename that header line and the blindness this case
  # expects is the bug — which is why the real scripts/ci-shard-d.sh says its readers depend on it.
  fresh_repo
  sed -i 's/chaos_alpha_runs_end_to_end/phantom_script_case/' "$repo/scripts/${FIX_STEP}"
  sed -i '2s/.*/# the marker is gone: this file is ordinary shell to the gate now/' \
    "$repo/scripts/${FIX_STEP}"
  expect "an unmarked script is not read as a CI step" 0 "0 findings" "!phantom_script_case"

  # A named script that is not in the repo, and a named list file that is not there: the two names
  # come from the pieces above so the gate does not flag its own source for the shapes it tests.
  fresh_repo
  printf '%s\n' "see scripts/${NO_TOOL} for the fix" >>"$repo/docs/fixture.md"
  expect "a scripts name that does not exist blocks" 1 "scripts/${NO_TOOL}"
  fresh_repo
  printf '%s\n' "          scripts/chaos-gate.sh --status 0 --label x x.log tests/${NO_LIST}" \
    >>"$repo/.github/workflows/ci.yml"
  expect "a tests txt list that does not exist blocks" 1 "tests/${NO_LIST}"

  # The other side of rule 4 (#681's shape, seen when #690 merged main): a self-test sandbox
  # script that a file CREATES itself (a cat redirect to its own scripts/ path) and then names
  # is not a dangling read — and a name it never writes still blocks from an executed line, so
  # the exception cannot excuse a typo.
  fresh_repo
  printf '%s\n' '#!/usr/bin/env bash' \
    "cat >scripts/${FIX_HELPER} <<'FIXED'" 'echo made' 'FIXED' \
    "bash scripts/${FIX_HELPER}" \
    "printf more >>scripts/${FIX_HELPER}" \
    >"$repo/scripts/nf-selfmaker.sh"
  expect "a script may name the scratch it writes itself" 0 "0 findings" "!::error"
  fresh_repo
  printf '%s\n' '#!/usr/bin/env bash' "bash scripts/${NO_TOOL}" >"$repo/scripts/nf-reader.sh"
  expect "an executed phantom scripts name still blocks" 1 "scripts/${NO_TOOL}"

  # The fail-closed net: a #[test] attribute the extractor cannot pair with an fn must fail the
  # gate rather than pass on the incomplete view (the chaos-gate #392 lesson).
  fresh_repo
  printf '%s\n' '#[test]' 'fn' 'broken_split_declaration() {}' >>"$repo/tests/chaos.rs"
  expect "an unpaired test declaration fails closed" 1 "extractor counted"

  echo
  if [ "$n_fail" -eq 0 ]; then
    echo "named-flakes-check --self-test: PASS (${n_pass} cases)"
    exit 0
  fi
  echo "named-flakes-check --self-test: FAIL (${n_fail} failing of $((n_pass + n_fail)))"
  exit 1
fi

run_check
