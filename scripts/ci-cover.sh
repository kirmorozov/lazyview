#!/usr/bin/env bash
# One proof per commit (lv-super, 2026-12-03: "reducing the ci time on prs ... critical"). A run of
# ci.yml SHORT-CIRCUITS when a COMPLETED, SUCCESSFUL run of ci.yml on the SAME head sha already ran
# what this run would run: `scope` then prints an empty scope, every other job skips, and `ci ok`
# reports green with the covering run's id in the job summary.
#
# Measured 2026-12-03 (lv-super): GitHub gives 20 concurrent jobs, a full run is 56 jobs / 9.7
# runner-hours, and EVERY open PR head carried 2-3 ci.yml runs on the same sha -- the pull_request
# run, the author's workflow_dispatch full run, and the ready_for_review run. The same commit was
# proven two or three times while the queue was the wall clock.
#
#   scripts/ci-cover.sh --decide       (the `scope` job) stdin: the `scripts/ci-cells.sh --scope` lines;
#                                      env: EVENT, SHA, RUN, REPO, BASE_SHA, GH_TOKEN.
#                                      Prints the FINAL scope output lines: the same keys plus
#                                      `covered=true|false` (+ covered_by/covered_tier/covered_url) and
#                                      `base_covered=true|false` (+ base_covered_by/base_covered_url),
#                                      with the run keys emptied when the completed successful runs of this
#                                      workflow on this head sha already proved this run's checks. The proof
#                                      is read PER CHECK over ALL of them together (#790): a check counts
#                                      when SOME such run has its SUCCESS check-run, so the checks this run
#                                      needs may sit in different runs of the head (a draft's base run and
#                                      the `ci:selected` dispatch that skipped those base jobs on #647).
#                                      `covered_by` names EVERY run the decision used, comma-separated
#                                      newest-first, and `covered_url` links the newest; the job summary
#                                      links each separately. A red, cancelled or in-progress run proves
#                                      nothing and enters neither the union nor `covered_by`.
#                                      `base_covered`
#                                      is the cheaper half of the same evidence, read per check rather
#                                      than for the whole run: the six cheap base jobs (`lint`, `helm`,
#                                      `supply-chain`, `library shape`, the two `optional features`)
#                                      skip on it even when the run must still execute its cells
#                                      (#647). `build test binaries` and `unit tests` are never in that
#                                      half: every cell and `unit tests` itself download THIS run's
#                                      `test-bins` artifact.
#   scripts/ci-cover.sh --needed       stdin: the same scope lines -> the check names this run must
#                                      pass, one per line (its proof set: what it runs and what `ci ok`
#                                      requires of it). `--decide` compares a candidate against this.
#   scripts/ci-cover.sh --base-need    stdin: the same scope lines -> the check names of the base jobs
#                                      this run would run that another run's SUCCESS can stand in for
#                                      (the six above; what `base_covered` is decided against).
#   scripts/ci-cover.sh --candidates   the candidate runs the API gives, as JSON (debug; what --decide
#                                      reads; LVS_COVER_JSON replaces the whole candidate call,
#                                      LVS_COVER_RUNS_JSON + LVS_COVER_JOBS_DIR replace only the two
#                                      API calls, so --self-test exercises the candidate loop itself)
#   scripts/ci-cover.sh --self-test    the whole rule on fixtures, no network: covered / not covered by
#                                      tier, a failed run, an in-progress run, another sha, one check
#                                      short, the run itself, a stale run, a moved base, a main push,
#                                      the nightly, ci:full on a draft (it runs the full set, so only a
#                                      full run covers it), a ci:selected draft run covering the ready
#                                      run (and a red / missing / foreign-sha proof NOT covering it), and
#                                      a base-only run NOT covering a ci:selected run (its cells must run);
#                                      then the base jobs (#647): every candidate on the head reaches the
#                                      decision (not only the last one the API listed), the cheap base
#                                      jobs covered by an earlier green run while the cells still run, one
#                                      base check missing from the proof NOT covering them, and a red proof
#                                      covering nothing; then `ci ok`'s must-list, driven over ci.yml's own
#                                      verdict step for every combination of covered and base_covered (#654:
#                                      a fully covered run asked its skipped `unit tests` for a SUCCESS);
#                                      then the UNION over every candidate of the head (#790, the shape of
#                                      PR #790's head d3bfd98b: a draft's base run and the `ci:selected`
#                                      dispatch that skipped those base jobs on #647 together cover the
#                                      ready run, EVERY run they used named newest-first), a check missing
#                                      from every candidate not covering, a check green only in a FAILED run
#                                      not covering, a check green only on ANOTHER sha not covering, and the
#                                      union over 3 fat candidates of 60 jobs each (the first try's jq
#                                      program ate 6.6 GiB building this union; the shell split must not)
#
# THE RULE, exactly:
#   * a candidate is a run of THIS workflow (ci.yml) with head_sha == this run's head sha, status
#     completed, conclusion success, event pull_request or workflow_dispatch, and not this run. A push
#     to main is not a candidate: it proves main's tree, not the pull request's merge ref.
#   * it is COVERED when EVERY check this run must pass has a SUCCESS check-run in at least ONE usable
#     candidate -- the checks may sit in DIFFERENT runs of the head, so the whole-run cover is decided
#     PER CHECK over the union of every usable candidate at once, not run by run (#790). A single candidate
#     that ran more than this run needs (a full run covering a fast one) still covers on its own and is
#     named alone; when no run covers alone but their union does, EVERY run the decision used is named. A
#     check NO candidate passed leaves the WHOLE set running here: skipped or executed as a whole, never
#     half. The tiers order as full >= ready >= fast, as lv-super's task states them, and `workflow_dispatch`
#     and a `ci:full` pull request's run are `full`; the cover names the tier read off the union used.
#   * A run that did not finish green carries NOTHING: a red, cancelled, in-progress or queued candidate
#     contributes no check to the union, exactly as it never covered on its own. This is the whole safety
#     of the union -- it is the same per-check statement #647's `base_covered` already makes, and a run
#     contributes a check only where it PASSED that check.
#   * in-progress and queued runs never cover (they can still go red), and neither does a failed one.
#   * a run older than LV_COVER_MAX_AGE_HOURS (24) never covers, and neither does one that started
#     before this PR's base commit existed: both proved an OLDER merge base, and main has moved.
#   * no ci.yml run has a manual-only check any more (#327): the 30-minute smoke and the two advisory
#     cluster legs are jobs of .github/workflows/soak.yml, the graph nightly.yml calls, so a manual run's
#     proof set is exactly the comprehensive set of this file and a completed successful pull request run
#     of the head can cover a manual run (the same all-or-nothing rule as every other tier). A branch
#     proves the smoke and the legs with `gh workflow run nightly.yml --ref <branch> -f long_soak=true`
#     (the wrapper forwards that box to soak.yml), and no pull request
#     can ever run them (scripts/ci-cells.sh rule 6).
#   * a push to main or v* and the nightly (schedule / workflow_call) never short-circuit: they are the
#     proof of main, and they run their set every time. No workflow calls ci.yml since #327 (the nightly
#     calls soak.yml), but the rule stays: whoever triggers a run of this file on main's tree next must
#     prove it too, not reuse somebody else's green.
#   * THE DRAFT PROVES THE READY RUN (owner 2026-12-06 "will it speed up ci/cd?"): a DRAFT pull request
#     labelled `ci:selected` (scripts/ci-cells.sh scope) or a `selected=true` dispatch runs the path-
#     selected required set on the head, so its check-runs sit there. When the lander marks the PR ready,
#     the ready_for_review run finds those completed successful pull_request/workflow_dispatch runs of the
#     SAME head sha as candidates and is COVERED by them -- ready costs the two cheap jobs (scope + `ci ok`)
#     instead of the path-selected set again. The decision is PER CHECK over the WHOLE set of usable
#     candidates, not per run: the ready run is skipped ONLY when every check it needs has its own SUCCESS
#     check-run on the exact head, whichever run carried it. That is what #790's head d3bfd98b needed -- the
#     draft's run carried `lint`, `helm`, `supply-chain`, `library shape` and the two `optional features`
#     and the `ci:selected` dispatch carried the path-selected cells (having SKIPPED those base jobs on
#     #647's `base_covered`), so the two together proved every check the ready run needed and the ready run
#     re-ran 33 jobs for over an hour for nothing. Any check with no SUCCESS on the exact head -- no run of
#     the head ran it, the only run that did went red or was cancelled, or its green sits on a different
#     sha -- forces the ready run to execute its whole set. So no required check is ever skipped without a
#     SUCCESS on the exact head (self_test cases 15-16, and 23-26 for the union).
#   * THE SAME EVIDENCE PER BASE JOB (owner 2026-12-08, #647, measured on PR #644 head 4d9cac0): the
#     `ci:selected` proof ran the path-selected set green on the head and the ready run still EXECUTED
#     the base jobs (lint, build test binaries, library shape, the two optional features, helm,
#     supply-chain), 15-25 min plus runner queueing where #615 promised ~1-2 min. Two things were wrong,
#     and both are pinned by the self-test now:
#       - `candidates` built its array with `jq -n`, which never reads the accumulator it was handed, so
#         EVERY candidate list held only the LAST run the API returned -- newest-first, so the OLDEST run
#         of the head: the draft's pre-label base run, which covers no ready run needing cells. The
#         covering `ci:selected` run was invisible and nothing short-circuited (case 17).
#       - a run is always skipped or executed AS A WHOLE (never half), which is the right shape for the
#         run; but while that cover was decided over ONE run, a candidate short of any one check sent the
#         whole ready run, base jobs included, back to the queue even when those checks had already
#         SUCCEEDED on the head in another green run of the same sha. #790 later lifted that single-run
#         limit for the whole-run cover too (the union above). So `base_covered` decides the six cheap,
#         self-contained base jobs per check: they skip when SOME completed successful run of this
#         workflow on the EXACT head sha has the SUCCESS check-run of EVERY one of them (case 18). A check
#         with no SUCCESS there is never skipped: one of the six missing from every candidate leaves the
#         whole group running (case 19), and so does a red or in-progress or foreign-sha or stale candidate
#         (case 20) -- `--jobs base` names the group, `--base-need` prints the six names for this run.
#     `build test binaries` and `unit tests` are deliberately NOT in that group, and that is not an
#     oversight: the cells and `unit tests` download THIS run's `test-bins` artifact
#     (actions/download-artifact carries no run-id), so a run that executes a cell must build them. They
#     are skipped only by the whole-run cover, where nothing runs at all.
#   * nothing here weakens what a landing needs: every check the cover skips has its SUCCESS check-run in
#     a completed successful run of this workflow on the EXACT head sha -- the same proof lv-super's landing
#     pass already reads (tmp/lvs-land-ready.sh). The union only changes WHICH green run of the head
#     carried each check, never WHERE it was proven: always this head sha, always a green run of ci.yml.
set -euo pipefail
cd "$(dirname "$0")/.."

CELLS=scripts/ci-cells.sh
MAX_AGE_HOURS=${LV_COVER_MAX_AGE_HOURS:-24}   # a run older than this proved an older merge base
WORKFLOW_NAME=ci                              # ci.yml's `name:`
# The jobs the map knows that are NOT in ci.yml: soak.yml's nightly graph (#327). No proof set of this
# file may name them (self_test case 10), and none of them may appear among ci.yml's jobs (case 14) --
# one definition, in scripts/ci-cells.sh, so the two files cannot drift apart.
NIGHTLY_JOBS=" $("$CELLS" --nightly-jobs) "

die() { echo "ci-cover: $*" >&2; exit 2; }

key() { sed -n "s/^$1=//p"; }   # one key of the scope lines on stdin

# ---- the proof set ---------------------------------------------------------------------------------
# What a run of one tier must pass: the check names the map gives that tier (`ci-cells.sh --jobs`, the
# same names `ci ok` reads). A docs-only run gets the prose set and a draft the base set, exactly as
# ci.yml gates them. Since #327 no tier adds anything of its own: the 30-minute smoke and the two
# advisory cluster legs are soak.yml's jobs, so no run of ci.yml — a manual one included — can be
# short of them, and none may claim them either (self_test case 10 pins both halves).
#   proof_set <units> <code> <heavy>
proof_set() {
  local units=$1 code=$2 heavy=$3
  if [ "$code" != true ]; then "$CELLS" --jobs none
  elif [ "$heavy" != true ]; then "$CELLS" --jobs base
  else "$CELLS" --jobs $units; fi
}

# the proof set of the run whose scope lines are on stdin
current_need() {
  local scope; scope=$(cat)
  proof_set "$(key units <<<"$scope")" "$(key code <<<"$scope")" "$(key heavy <<<"$scope")"
}

# ---- the base jobs another run's SUCCESS can stand in for (#647) ------------------------------------
# The six cheap, self-contained base jobs: what `--jobs base` lists (the ONE definition, so the names
# cannot drift from ci.yml) minus the five checks every run executes for itself --
#   `run scope` and `ci ok`  the gate and the verdict: they report on every run, covered or not,
#   `build test binaries`   every cell and `unit tests` download THIS run's `test-bins` artifact
#                           (actions/download-artifact carries no run-id), so a run that runs a cell has
#                           to build the binaries itself -- skipping the build would fail the cell,
#   `unit tests`            same artifact, same reason (and it is a required check of every PR),
#   `golden plans`          same artifact, same reason: its head side runs THIS run's lib test
#                           binary from the `test-bins` artifact (scripts/golden-plans.sh dump),
#                           so a run that builds has to run it -- skipping it on another run's
#                           SUCCESS would not save the build, only lose the verdict.
# So a run that must execute its cells still skips the six: the whole point of #647, because the ready
# run of a head whose `ci:selected` proof already went green was paying 15-25 min for lint, helm,
# supply-chain, library shape and the two feature builds a green run of the SAME sha had already proven.
base_names() {
  comm -23 <(printf '%s\n' "$("$CELLS" --jobs base)" | grep -v '^$' | sort -u) \
           <(printf '%s\n' "$("$CELLS" --names scope ci-ok unit build-tests golden-plans)" | grep -v '^$' | sort -u)
}

# the six names THIS run would run and no other job of this run needs an artifact from: the base group
# intersected with the run's own proof set, so a docs-only run is asked about `lint` alone and a run that
# never starts `helm` is never told helm was covered. stdin: the scope lines.
base_need() {
  local scope need
  scope=$(cat)
  need=$(current_need <<<"$scope")
  comm -12 <(printf '%s\n' "$need" | grep -v '^$' | sort -u) <(base_names)
}

# the names a COMPREHENSIVE run legitimately does not have: this run needs them and `--jobs full` does
# not list them, because the map replaces them (`groups` replaces `lts` and `slow`, `chaos` replaces
# `chaos2`: scripts/ci-cells.sh normalize). The whole mysql and mariadb group cells prove what those
# narrower cells prove, so a full run still covers them. Nothing else may be missing from a candidate:
# since #327 there is no manual-only check to excuse (the nightly's smoke is not a check of this file,
# so it never lands in a need set to begin with).
#   dropped_by_full <need>
dropped_by_full() {
  comm -23 <(printf '%s\n' "$1" | grep -v '^$' | sort -u) \
           <(printf '%s\n' "$("$CELLS" --jobs full)" | grep -v '^$' | sort -u)
}

# ---- the candidates --------------------------------------------------------------------------------
# one `gh api` call with ONE bounded retry. #489's rule for the flaky side of the API, applied to this
# script's own calls: a transient 502 here (seen on a jobs page while measuring #647) would fail the
# assignment, `set -e` would end the script, and `scope` -- the ONE job every other job and `ci ok`
# waits on -- would go red on a commit a green run already proved. One retry, then the failure is
# reported to the caller, which drops that candidate rather than guessing (see candidates).
# The two streams stay apart: gh's own messages go to a file and only into the note, never into the data,
# because a line of `gh:` noise read as a job name would decide a cover (and read as a missing check).
gh_api() {
  local out rc='' errf
  errf=$(mktemp)
  # `|| rc=$?` and not `if ...; then ...; fi` + `rc=$?`: after a failed `if` condition with no else, the
  # `if` STATEMENT succeeded, so $? there is 0 and a dead call would have been reported as an empty,
  # successful answer.
  out=$(gh api "$@" 2>"$errf") || rc=$?
  if [ -z "$rc" ]; then printf '%s\n' "$out"; rm -f "$errf"; return 0; fi
  echo "ci-cover: gh api $* failed (rc=$rc: $(head -n1 "$errf")), retrying once" >&2
  sleep 5   # bounded backoff for a transient API error, not a wait for a condition
  rc=''
  out=$(gh api "$@" 2>>"$errf") || rc=$?
  if [ -z "$rc" ]; then printf '%s\n' "$out"; rm -f "$errf"; return 0; fi
  echo "ci-cover: gh api $* failed again (rc=$rc: $(head -n1 "$errf"))" >&2
  rm -f "$errf"
  return $(( rc > 0 ? rc : 1 ))
}

# the run objects of this workflow on this head sha that can carry a proof: completed, successful, and
# of event pull_request or workflow_dispatch. The filter sits here (to keep the job calls few) AND again
# in decide, so the self-test really tests it. LVS_COVER_RUNS_JSON replaces this call in the self-test.
runs_on_head() {
  [ -z "${LVS_COVER_RUNS_JSON:-}" ] || { jq -c 'if type == "array" then . else [.] end' "$LVS_COVER_RUNS_JSON"; return 0; }
  local repo=${REPO:-${GITHUB_REPOSITORY:-}} sha=${SHA:-} out
  [ -n "$repo" ] && [ -n "$sha" ] || die "--candidates needs SHA and REPO, or LVS_COVER_JSON / LVS_COVER_RUNS_JSON"
  out=$(gh_api "repos/$repo/actions/runs" -X GET -f head_sha="$sha" -f per_page=100) || return 1
  jq -c --arg sha "$sha" --arg wf "$WORKFLOW_NAME" '[.workflow_runs[]
      | select(.name == $wf and .head_sha == $sha
               and .status == "completed" and .conclusion == "success"
               and (.event == "pull_request" or .event == "workflow_dispatch"))]' <<<"$out"
}

# the names of the jobs that PASSED in one run, one per line. LVS_COVER_JOBS_DIR replaces this call with
# a directory of `<run-id>` files of exactly that shape (the self-test's fixtures).
jobs_passed() { # <run-id>
  local repo=${REPO:-${GITHUB_REPOSITORY:-}} f out
  if [ -n "${LVS_COVER_JOBS_DIR:-}" ]; then
    f="$LVS_COVER_JOBS_DIR/$1"
    [ -f "$f" ] || die "no passed-job list for run $1 in LVS_COVER_JOBS_DIR"
    cat "$f"; return 0
  fi
  # the status is checked here, not by `set -e` at the caller: a candidate whose jobs could not be read
  # is DROPPED with a warning (candidates), never silently folded in with an empty job list -- an empty
  # list would read as "that run proved nothing", which is safe but says nothing to whoever looks.
  out=$(gh_api "repos/$repo/actions/runs/$1/jobs?per_page=100" --paginate \
           --jq '.jobs[] | select(.conclusion == "success") | .name') || return 1
  [ -n "$out" ] || return 0
  printf '%s\n' "$out"
}

# The runs of this workflow on this head sha, as one JSON array; each entry is the API's run object plus
# `jobs`: the names of the jobs that PASSED in it. EVERY run of the list becomes exactly one entry --
# #647 is this loop's own bug: it folded the entries into a shell accumulator with `jq -n`, and `-n`
# never reads the input it is handed, so `.` was null and the array was always the LAST entry alone --
# newest-first from the API, so the OLDEST run of the head, a draft's pre-label base run, which covers no
# ready run that needs its cells. The `ci:selected` proof that did cover it never reached the decision,
# the ready run ran its whole set again, and no test saw it because every fixture took the
# LVS_COVER_JSON shortcut past this loop. The entries are now written to a file and SLURPED by one jq
# call: no accumulator a `-n` can empty, and case 17 drives this loop offline.
# An API that answers nothing costs this run its cover, and nothing else: no candidate, no short-circuit,
# the run proves its own set. `scope` never goes red because the API had a bad minute -- it is the one job
# every other job and `ci ok` waits on.
candidates() {
  [ -z "${LVS_COVER_JSON:-}" ] || { jq -c 'if type == "array" then . else [.] end' "$LVS_COVER_JSON"; return 0; }
  local list run id names
  local -a ent=()
  if ! list=$(runs_on_head); then
    echo "::warning title=one proof per commit::the run list for this head sha could not be read, so this run has no candidates: it proves its own set (scripts/ci-cover.sh)" >&2
    echo '[]'; return 0
  fi
  while read -r run; do
    [ -n "$run" ] || continue
    id=$(jq -r '.id' <<<"$run")
    [ "$id" != "${RUN:-}" ] || continue
    if ! names=$(jobs_passed "$id"); then
      echo "::warning title=one proof per commit::the job list of run $id could not be read, so it is not a candidate: a run nobody can read the evidence of proves nothing (scripts/ci-cover.sh)" >&2
      continue
    fi
    ent+=("$(jq -c --argjson j "$(jq -ncR '[inputs]' <<<"$names")" '. + {jobs: $j}' <<<"$run")")
  done <<<"$(jq -c '.[]' <<<"$list")"
  printf '%s\n' "${ent[@]}" | jq -sc '.'
}

# the moment this run's base commit was made: a candidate that started before it tested an older main
base_date() {
  [ -z "${LVS_COVER_BASE_DATE:-}" ] || { printf '%s' "$LVS_COVER_BASE_DATE"; return 0; }
  local repo=${REPO:-${GITHUB_REPOSITORY:-}}
  [ -n "${BASE_SHA:-}" ] && [ -n "$repo" ] || return 0
  gh api "repos/$repo/commits/$BASE_SHA" --jq '.commit.committer.date' 2>/dev/null || true
}

epoch() { date -u -d "$1" +%s 2>/dev/null || true; }   # empty when the time is unreadable

# a candidate is usable when it is recent and it postdates our base commit (an unreadable time keeps
# it: the head-sha match is the real rule, these two only hold back a run of an older merge base)
usable() { # <started_at>
  local t now b
  t=$(epoch "$1")
  [ -n "$t" ] || return 0
  now=$(date -u +%s)
  [ $(( now - t )) -le $(( MAX_AGE_HOURS * 3600 )) ] || return 1
  if [ -n "${BASE_DATE:-}" ]; then
    b=$(epoch "$BASE_DATE")
    [ -z "$b" ] || [ "$t" -ge "$b" ] || return 1
  fi
  return 0
}

# the checks of `need` (one per line) that are missing from `jobs` (one per line), sorted
missing_from() { # <need> <jobs>
  comm -23 <(printf '%s\n' "$1" | grep -v '^$' | sort -u) \
           <(printf '%s\n' "$2" | grep -v '^$' | sort -u)
}

# does this candidate prove this run? <need> <jobs>
#   * every check this run must pass passed in it, or
#   * it ran the whole comprehensive set and every name this run needs that it lacks is one the map
#     itself drops at that tier (`groups` replaces `lts`, `chaos` replaces `chaos2`: dropped_by_full) --
#     the group cells run those flavors with the slow tier, so the proof is there under another name.
# In-progress, queued and failed candidates never reach here: decide filters them out.
covers() { # <need> <jobs>
  local missing allowed
  missing=$(missing_from "$1" "$2")
  [ -n "$missing" ] || return 0
  [ -z "$(missing_from "$("$CELLS" --jobs full)" "$2")" ] || return 1
  allowed=$(dropped_by_full "$1")
  [ -z "$(comm -23 <(printf '%s\n' "$missing" | grep -v '^$' | sort -u) <(printf '%s\n' "$allowed" | grep -v '^$' | sort -u))" ]
}

# the tier to NAME a candidate by: `full` ran the comprehensive set, `ready` ran integration cells on
# top of the base checks, `fast` ran the base checks (the order lv-super's task gives: full >= ready >=
# fast). It is read off the candidate's own job names, so it needs no guess about the PR's labels then.
tier_of() { # <jobs, one name per line>
  local jobs; jobs=$(cat)
  [ -z "$(missing_from "$("$CELLS" --jobs full)" "$jobs")" ] && { echo full; return 0; }
  [ -z "$(missing_from "$("$CELLS" --jobs base)" "$jobs")" ] && grep -q '^integration (' <<<"$jobs" && { echo ready; return 0; }
  echo fast
}

# ---- decide ----------------------------------------------------------------------------------------
# Reads the scope lines, asks for the candidates, prints the final scope output lines (and the job
# summary section). When a candidate covers, the keys every other job reads come back EMPTY -- that is
# what skips them, since each one already gates on a scope output -- and `covered=true` names it.
decide() {
  local scope; scope=$(cat)
  local ev=${EVENT:-}
  case $ev in
    pull_request|workflow_dispatch) ;;
    push|schedule|workflow_call)   # main, a tag and the nightly prove their own tree: never short-circuit
      emit "$scope" false '' '' '' ''; return 0;;
    *) die "--decide: EVENT '$ev' is not pull_request, workflow_dispatch, push, schedule or workflow_call";;
  esac
  if [ -z "${SHA:-}" ]; then
    echo "::warning title=one proof per commit::the event carries no head sha, so this run cannot look for a covering run: it runs its own set" >&2
    emit "$scope" false '' '' '' ''; return 0
  fi

  local need; need=$(current_need <<<"$scope")
  local bneed; bneed=$(base_need <<<"$scope")
  local BASE_DATE; BASE_DATE=$(base_date)
  local cands; cands=$(candidates)
  local c id st jobs seen=0
  local best_id='' best_url='' best_st='' best_jobs='' near_id='' near_missing=''
  local bbest_id='' bbest_url='' bbest_st=''
  # #790: the passed job names of EVERY usable candidate, folded into one union, and one line per usable
  # run (`<started_at>\t<id>\t<url>`) so a cover the union makes can name every run it used, newest first.
  local union_jobs='' usable_recs='' proofs=''
  while read -r c; do
    [ -n "$c" ] || continue
    id=$(jq -r '.id' <<<"$c")
    [ "$id" != "${RUN:-}" ] || continue
    [ "$(jq -r '.head_sha // ""' <<<"$c")" = "$SHA" ] || continue
    [ "$(jq -r '.status // ""' <<<"$c")" = completed ] || continue
    [ "$(jq -r '.conclusion // ""' <<<"$c")" = success ] || continue
    case $(jq -r '.event // ""' <<<"$c") in pull_request|workflow_dispatch) ;; *) continue;; esac
    st=$(jq -r '.run_started_at // .created_at // ""' <<<"$c")
    seen=$(( seen + 1 ))
    usable "$st" || continue
    jobs=$(jq -r '.jobs[]?' <<<"$c")
    # #790: fold this candidate's PASSED jobs into the union the whole-run decision reads below, and
    # remember the run itself. Only runs that cleared every filter above (this workflow, the exact head
    # sha, completed, successful, the right event, recent, after our base commit) ever reach here, so the
    # union can never take a check from a red, cancelled, in-progress, foreign-sha or stale run.
    union_jobs+=$'\n'"$jobs"
    usable_recs+="${st}"$'\t'"${id}"$'\t'"$(jq -r '.html_url // ""' <<<"$c")"$'\n'
    # the per-check half of the same evidence (#647): the candidate that carries EVERY base check this
    # run would run, newest first. Independent of the whole-run cover below: a run whose cells must run
    # still honours the base check-runs that already SUCCEEDED on this exact head.
    if [ -n "$bneed" ] && [ -z "$(missing_from "$bneed" "$jobs")" ] &&
       { [ -z "$bbest_id" ] || { [ -n "$(epoch "$st")" ] && [ "$(epoch "$st")" -gt "$(epoch "$bbest_st")" ]; }; }; then
      bbest_id=$id; bbest_st=$st; bbest_url=$(jq -r '.html_url // ""' <<<"$c")
    fi
    if ! covers "$need" "$jobs"; then
      # the nearest near miss, for the summary: what a run of this sha would still have to add
      [ -n "$near_id$best_id" ] || { near_id=$id; near_missing=$(printf '%s' "$(missing_from "$need" "$jobs")" | paste -sd, -); }
      continue
    fi
    if [ -z "$best_id" ] || { [ -n "$(epoch "$st")" ] && [ "$(epoch "$st")" -gt "$(epoch "$best_st")" ]; }; then
      best_id=$id; best_st=$st; best_jobs=$jobs; best_url=$(jq -r '.html_url // ""' <<<"$c"); near_missing=''
    fi
  done < <(jq -c '.[]?' <<<"$cands")

  local covered=false by='' tier='' url='' base_covered=false base_by='' base_url='' proofs=''
  if [ -n "$best_id" ]; then
    covered=true; by=$best_id; url=$best_url
    tier=$(tier_of <<<"$best_jobs")
    proofs=$best_id$'\t'$best_url
    # the run that covers the whole run carries its base check-runs too (`covers` proved every name this
    # run needs, the base six among them), so the jobs that gate on base_covered skip with it.
    [ -n "$bneed" ] && { base_covered=true; base_by=$by; base_url=$url; }
  elif [ -n "$union_jobs" ] && covers "$need" "$union_jobs"; then
    # THE UNION OVER EVERY CANDIDATE OF THE HEAD (#790, PR #790's head d3bfd98b). No SINGLE green run of
    # this head carried every check this run needs, but the green runs of the head TOGETHER do, so the
    # whole-run cover is decided PER CHECK over all of them at once: `covers` just read the union and it
    # found every check `need` has its SUCCESS in at least one of them. This is the shape that cost the
    # ready run of #790 over an hour and 33 jobs: the draft's run carried `lint`, `helm`, `supply-chain`,
    # `library shape` and the two `optional features`, the `ci:selected` dispatch carried the path-selected
    # cells and had SKIPPED those base jobs on #647's `base_covered`, so neither run alone covered the
    # ready run although EVERY check it needed had a SUCCESS on its own exact head. The guarantee is the
    # one the single-run rule always made and `base_covered` (#647) makes per check already: a run
    # contributes a check only where it PASSED that check, and it contributed NOTHING at all unless it
    # finished green (a red, cancelled, in-progress or queued candidate never entered the union), so no
    # required check is ever skipped without a SUCCESS check-run on the exact head sha. A check NO green
    # run of the head passed leaves the whole set running here, exactly as before. Name every run the
    # union used, newest first; `covered_url` and the summary link the newest one, and the summary links
    # each separately.
    covered=true
    by=$(printf '%s\n' "$usable_recs"   | LC_ALL=C sort -r | awk -F'\t' 'NF{print $2}' | paste -sd, -)
    url=$(printf '%s\n' "$usable_recs"  | LC_ALL=C sort -r | awk -F'\t' 'NF{print $3; exit}')
    proofs=$(printf '%s\n' "$usable_recs" | LC_ALL=C sort -r | awk -F'\t' 'NF{print $2"\t"$3}')
    tier=$(tier_of <<<"$union_jobs")
    [ -n "$bneed" ] && { base_covered=true; base_by=$by; base_url=$url; }
  elif [ -n "$bbest_id" ]; then
    base_covered=true; base_by=$bbest_id; base_url=$bbest_url
  fi
  emit "$scope" "$covered" "$by" "$tier" "$url" "$base_covered" "$base_by" "$base_url"
  summary "$covered" "$by" "$tier" "$url" "$scope" "$need" "$seen" "$near_id" "$near_missing" \
          "$base_covered" "$base_by" "$base_url" "$proofs"
}

# the scope output lines: the map's keys (what this run WANTED, kept for the record) plus the covered
# keys. On a cover the keys the jobs gate on come back EMPTY and are printed ONCE (a duplicate key in
# $GITHUB_OUTPUT is whatever GitHub last read, and a run that half skipped is worse than one that did):
# `units` and `full` stay what the map decided, so the run still records the tier it was.
# The last three arguments are the BASE cover (#647): the six cheap base jobs skip on it while the run
# keeps every other key the map gave it, so a run that still owes its cells runs them and pays nothing
# for what a green run of this exact head already proved.
emit() { # <scope> <covered> <by> <tier> <url> [base-covered] [base-by] [base-url]
  local scope=$1 covered=$2 by=$3 tier=$4 url=$5
  local bcovered=${6:-false} bby=${7:-} burl=${8:-}
  if [ "$covered" = true ]; then
    grep -vE '^(covered|covered_by|covered_tier|covered_url|base_covered|base_covered_by|base_covered_url|code|heavy|cells|pg|multi|pgsrc|e2e|soak|soak30|cluster)=' <<<"$scope"
    echo "covered=true"; echo "covered_by=$by"; echo "covered_tier=$tier"; echo "covered_url=$url"
    echo "code=false"; echo "heavy=false"; echo "cells=[]"; echo "pg=off"
    echo "multi=false"; echo "pgsrc=false"; echo "e2e=false"; echo "soak=false"; echo "soak30=false"
    echo "cluster=false"
  else
    grep -vE '^(covered|covered_by|covered_tier|covered_url|base_covered|base_covered_by|base_covered_url)=' <<<"$scope"
    echo "covered=false"; echo "covered_by="; echo "covered_tier="; echo "covered_url="
  fi
  echo "base_covered=$bcovered"; echo "base_covered_by=$bby"; echo "base_covered_url=$burl"
}

summary() { # <covered> <by> <tier> <url> <scope> <need> <seen> <near-id> <near-missing> [base-cov] [base-by] [base-url] [proofs]
  [ -n "${GITHUB_STEP_SUMMARY:-}" ] || return 0
  local covered=$1 by=$2 tier=$3 url=$4 scope=$5 need=$6 seen=$7 near=$8 near_missing=$9
  local bcovered=${10:-false} bby=${11:-} burl=${12:-} proofs=${13:-}
  local n bn repo=${REPO:-${GITHUB_REPOSITORY:-}}
  n=$(printf '%s\n' "$need" | grep -cv '^$' || true)
  bn=$(printf '%s\n' "$(base_need <<<"$scope")" | grep -cv '^$' || true)
  {
    echo "### one proof per commit"
    echo
    if [ "$covered" = true ]; then
      # one run carried the whole set, or (#790) the checks are spread over several green runs of the
      # exact head -- then every run the decision used is named and linked, newest first.
      local nproof pid purl prf
      prf=${proofs:-$by$'\t'$url}
      nproof=$(printf '%s\n' "$prf" | grep -cv '^$' || true)
      if [ "$nproof" = 1 ]; then
        IFS=$'\t' read -r pid purl <<<"$prf"
        echo "Covered by run [$pid](${purl:-$url}) ($tier tier, the same head sha \`${SHA:0:8}\`): its $n checks passed there, so this run started none of them."
        echo
        echo "Read the logs and the artifacts of that run, not this one: \`ci ok\` is green on this head sha with run \`$pid\` as its evidence."
      else
        echo "Covered by $n checks spread over $nproof completed successful $tier runs of this workflow on the same head sha \`${SHA:0:8}\`: every check this run needed had a SUCCESS there, so it started none of them. The runs the proof used, newest first:"
        while IFS=$'\t' read -r pid purl; do
          [ -n "$pid" ] || continue
          echo "- [$pid](${purl:-https://github.com/${repo}/actions/runs/$pid})"
        done <<<"$proofs"
        echo
        echo "Read the logs and the artifacts of those runs, not this one: \`ci ok\` is green on this head sha with them as its evidence."
      fi
    else
      echo "No covering run on \`${SHA:0:8}\`: this run proves its own $n checks (tier: full=$(key full <<<"$scope"), $(key heavy <<<"$scope")=heavy means the heavy set runs)."
      if [ "$bcovered" = true ]; then
        echo
        echo "The $bn base checks of this run are covered per check by run [$bby]($burl), which has the SUCCESS check-run of every one of them on this exact head: \`lint\`, \`helm\`, \`supply-chain\`, \`library shape\` and the two \`optional features\` skip. \`build test binaries\`, \`unit tests\` and the cells this run selects still run here (they take this run's own \`test-bins\` artifact)."
      fi
      if [ -n "$near" ]; then
        echo
        echo "The nearest run on this sha, [$near](https://github.com/$repo/actions/runs/$near), is missing $(printf '%s' "$near_missing" | awk -F, '{print NF}') of them: \`$near_missing\`."
      fi
    fi
  } >> "$GITHUB_STEP_SUMMARY"
  return 0
}

# ---- self-test ---------------------------------------------------------------------------------------
# The rule, on fixtures: no network, no API. The job lists come from scripts/ci-cells.sh itself, so a
# fixture says "a full run passed everything the map says a full run runs" instead of a copy that
# could drift from the map.
self_test() {
  local rc=0
  err() { echo "::error title=ci-cover self-test::$*" >&2; rc=1; }
  local dir; dir=$(mktemp -d); trap 'rm -rf "$dir"' RETURN
  local NOW OLD FUTURE
  NOW=$(date -u -d '-30 minutes' +%FT%TZ)
  OLD=$(date -u -d "$(( MAX_AGE_HOURS + 6 )) hours ago" +%FT%TZ)
  FUTURE=$(date -u -d '+2 hours' +%FT%TZ)
  # distinct recent times (all usable) so a union cover's newest-first `covered_by` order is pinned
  local AGO2 AGO3 AGOBASE
  AGO2=$(date -u -d '-90 minutes' +%FT%TZ)
  AGO3=$(date -u -d '-150 minutes' +%FT%TZ)
  AGOBASE=$(date -u -d '-6 hours' +%FT%TZ)
  local SHA=1111111111111111111111111111111111111111 OTHER=2222222222222222222222222222222222222222 RUN=1
  local FILES=$'src/engine.rs\ntests/regressions.rs'
  local EV=pull_request

  # the job lists of each tier, from the map itself
  printf '%s\n' "$("$CELLS" --jobs full)"        > "$dir/full"
  printf '%s\n' "$("$CELLS" --jobs base)"        > "$dir/base"
  # the nightly's own checks (soak.yml's 30-minute smoke, since #327). They are in NO proof set of this
  # file -- case 10 pins that, and pins that a pull request's run can therefore cover a manual run.
  printf '%s\n' "$("$CELLS" --soak30-names)"                > "$dir/soak30"
  printf '%s\n' "$("$CELLS" --names gr84-mp galera114-rsu)" > "$dir/advisory"
  local units; units=$(EVENT=pull_request DRAFT=false LABELS='[]' "$CELLS" --scope <<<"$FILES" | key units)
  printf '%s\n' "$(proof_set "$units" true true)" > "$dir/ready"
  # a ready pull request's run that skipped the cells (the #358 class of a candidate short of a check)
  grep -v '^integration (' "$dir/ready" > "$dir/ready-nocells"
  # the base list minus ONE of the six cheap base jobs (case 19): the shape of a head whose
  # `library shape (--no-default-features)` never succeeded, which must not cover the group (#647)
  grep -v '^library shape (' "$dir/base" > "$dir/base-no-shape"

  # every job of ci.yml as "id<TAB>needs<TAB>if" ("-" for a missing needs:/if: two TABs in a row would be
  # one field to `read`). Read by case 14 and by case 21's #647 gates.
  yml_jobs() {
    awk '
      # "-" for a missing needs:/if: two TABs in a row would be one field to `read`.
      /^jobs:/ { injobs = 1; next }
      injobs && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ {
        if (id != "") print id "\t" (needs == "" ? "-" : needs) "\t" (ifline == "" ? "-" : ifline)
        id = $1; sub(/:$/, "", id); needs = ""; ifline = ""; next }
      id && /^    needs:/ && needs == "" { sub(/^    needs:[[:space:]]*/, ""); needs = $0; next }
      id && /^    if:/ && ifline == "" { sub(/^    if:[[:space:]]*/, ""); ifline = $0; next }
      END { if (id != "") print id "\t" (needs == "" ? "-" : needs) "\t" (ifline == "" ? "-" : ifline) }' .github/workflows/ci.yml
  }

  # cand <id> <sha> <event> <status> <conclusion> <started_at> <jobs-file> -> one candidate JSON
  cand() {
    jq -nc --argjson id "$1" --arg sha "$2" --arg ev "$3" --arg st "$4" --arg concl "$5" --arg at "$6" \
           --arg url "https://github.com/o/r/actions/runs/$1" --slurpfile j <(jq -Rn '[inputs]' < "$7") \
           '{id: $id, head_sha: $sha, name: "ci", event: $ev, status: $st, conclusion: $concl,
             run_started_at: $at, html_url: $url, jobs: $j[0]}'
  }
  # fixture <candidate-json>... -> $dir/c.json (one compact object per argument, slurped into an array)
  fixture() { printf '%s\n' "$@" | jq -sc '.' > "$dir/c.json"; }
  scope_of() { # <draft> <labels> <files>
    EVENT=pull_request DRAFT=$1 LABELS=$2 "$CELLS" --scope <<<"$3"
  }
  # the decided lines of one case: <scope> <cands-file> (EVENT from $EV, the fixtures replace the API)
  out_of() {
    LVS_COVER_JSON="$2" LVS_COVER_BASE_DATE="${BASE_DATE_OVERRIDE:-$NOW}" EVENT="$EV" SHA="$SHA" RUN="$RUN" \
      REPO=o/r LV_COVER_MAX_AGE_HOURS="$MAX_AGE_HOURS" decide <<<"$1"
  }
  covered_of() { out_of "$1" "$2" | sed -n 's/^covered=//p'; }
  base_covered_of() { out_of "$1" "$2" | sed -n 's/^base_covered=//p'; }

  # ---- the fixtures that drive `candidates` ITSELF (case 17, #647) ----------------------------------
  # LVS_COVER_JSON hands decide a finished candidate array and skips the loop that builds one; these two
  # replace only the two API calls (the run list, and the names that PASSED in a run), so case 17 tests
  # the loop that lost every candidate but the last.
  # runrec <id> <sha> <event> <started_at> -> the API's run object, WITHOUT the job names
  runrec() {
    jq -nc --argjson id "$1" --arg sha "$2" --arg ev "$3" --arg at "$4" \
           --arg url "https://github.com/o/r/actions/runs/$1" \
           '{id: $id, head_sha: $sha, name: "ci", event: $ev, status: "completed", conclusion: "success",
             run_started_at: $at, html_url: $url}'
  }
  runs_fixture() { mkdir -p "$dir/jobs"; printf '%s\n' "$@" | jq -sc '.' > "$dir/runs.json"; }
  jobs_fixture() { cp "$2" "$dir/jobs/$1"; }   # <run-id> <jobs-file of passed names>
  # decide with the candidate loop really running: LVS_COVER_JSON would step past it
  out_of_api() {
    LVS_COVER_RUNS_JSON="$dir/runs.json" LVS_COVER_JOBS_DIR="$dir/jobs" \
      LVS_COVER_BASE_DATE="${BASE_DATE_OVERRIDE:-$NOW}" EVENT="$EV" SHA="$SHA" RUN="$RUN" \
      REPO=o/r LV_COVER_MAX_AGE_HOURS="$MAX_AGE_HOURS" decide <<<"$1"
  }
  cands_api() {
    LVS_COVER_RUNS_JSON="$dir/runs.json" LVS_COVER_JOBS_DIR="$dir/jobs" \
      REPO=o/r SHA="$SHA" RUN="$RUN" candidates
  }

  local sc cov decided
  # 1. COVERED BY TIER: a completed successful full run (a manual run) covers a ready pull request,
  #    and the summary names it `full`.
  sc=$(scope_of false '[]' "$FILES")
  fixture "$(cand 10 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full")"
  [ "$(covered_of "$sc" "$dir/c.json")" = true ] || err "a completed successful full run on the same head sha did not cover a ready pull request"
  [ "$(out_of "$sc" "$dir/c.json" | sed -n 's/^covered_tier=//p')" = full ] || err "the covering full run was not named tier full"
  decided=$(out_of "$sc" "$dir/c.json") || err "the covered-run decision failed"
  grep -qx 'code=false' <<<"$decided" || err "a covered run still told the jobs to run (code is not false)"
  grep -qxF 'cells=[]' <<<"$decided" || err "a covered run still gave the integration matrix cells"
  grep -qx 'covered_by=10' <<<"$decided" || err "the covered run did not name the covering run id"

  # 2. NOT COVERED BY TIER: a ready pull request's own run does not cover a `ci:full` run -- the label
  #    is the comprehensive set, and the other flavors and the advisory group are missing there.
  sc=$(scope_of false '["ci:full"]' "$FILES")
  fixture "$(cand 11 "$SHA" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a pull request's own run covered a ci:full run: the label must run the comprehensive set here"

  # 3. a FAILED run never covers: same sha, the same jobs, conclusion failure.
  sc=$(scope_of false '[]' "$FILES")
  fixture "$(cand 12 "$SHA" pull_request completed failure "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a completed FAILED run covered this run"

  # 4. an IN-PROGRESS or QUEUED run never covers: it can still go red.
  fixture "$(cand 13 "$SHA" pull_request in_progress "" "$NOW" "$dir/ready")" \
          "$(cand 14 "$SHA" pull_request queued "" "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "an in-progress or queued run covered this run"

  # 5. ANOTHER SHA never covers: a proof is of a commit, not of a branch.
  fixture "$(cand 15 "$OTHER" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a run on another head sha covered this run"

  # 6. ONE MISSING CHECK is enough: the candidate ran no integration cell.
  fixture "$(cand 16 "$SHA" pull_request completed success "$NOW" "$dir/ready-nocells")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a candidate that ran no integration cell covered a run that needs one"

  # 7. the run never covers ITSELF.
  fixture "$(cand 1 "$SHA" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "this run covered itself"

  # 8. a STALE run never covers, and neither does one that started before this PR's base commit
  #    existed: both proved an older merge base than the one this run merges.
  fixture "$(cand 17 "$SHA" pull_request completed success "$OLD" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a run older than $MAX_AGE_HOURS h covered this run"
  fixture "$(cand 18 "$SHA" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(BASE_DATE_OVERRIDE=$FUTURE covered_of "$sc" "$dir/c.json")" = false ] \
    || err "a run that started before the base commit was made covered this run"

  # 9. a MAIN PUSH and the NIGHTLY never short-circuit, with a covering full run sitting right there.
  fixture "$(cand 19 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full")"
  local push_scope='units=full
code=true
heavy=true
full=true
cells=[]
pg=full
multi=true
pgsrc=true
e2e=true
soak=true
soak30=false
cluster=true'
  for EV in push schedule workflow_call; do
    cov=$(out_of "$push_scope" "$dir/c.json")
    [ "$(sed -n 's/^covered=//p' <<<"$cov")" = false ] || err "a $EV run short-circuited: main, a tag and the nightly run their set every time"
    grep -qx 'code=true' <<<"$cov" || err "the $EV scope was emptied: main and the nightly keep their own set"
    grep -qxF 'cells=[]' <<<"$cov" || err "the $EV scope lost the matrix the map gave it"
  done
  EV=pull_request

  # 10. NO MANUAL-ONLY CHECK any more (#327). The 30-minute smoke and the two advisory cluster legs are
  #     jobs of soak.yml, the graph nightly.yml calls, so a manual run of ci.yml claims no check the
  #     comprehensive set does not already claim, and a completed successful pull request run of the head
  #     can stand in for it. Both halves are pinned: a proof set that grew a nightly check back would make
  #     every manual run un-coverable (nothing here can ever pass those names), and the cover stays
  #     all-or-nothing -- a smaller run still covers nothing.
  printf '%s\n' "$(EVENT=workflow_dispatch proof_set full true true)" > "$dir/dispatch"
  local nn
  while read -r nn; do
    [ -n "$nn" ] || continue
    if grep -qxF "$nn" "$dir/dispatch"; then
      err "a manual run's proof set names the nightly's '$nn': that job moved to soak.yml in #327, so no run of ci.yml can ever pass it and no manual run could ever be covered"
    fi
  done < <(cat "$dir/soak30" "$dir/advisory")
  local dscope='units=full
code=true
heavy=true
full=true
cells=[]
pg=full
multi=true
pgsrc=true
e2e=true
soak=true
soak30=false
cluster=false'
  fixture "$(cand 20 "$SHA" pull_request completed success "$NOW" "$dir/full")"
  EV=workflow_dispatch
  [ "$(covered_of "$dscope" "$dir/c.json")" = true ] \
    || err "a completed successful pull request full run did not cover a manual run: with the nightly's jobs in soak.yml a manual run needs exactly the comprehensive set (#327), so the old manual-only exception is gone"
  fixture "$(cand 21 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full")"
  [ "$(covered_of "$dscope" "$dir/c.json")" = true ] || err "an earlier manual run did not cover this manual run"
  fixture "$(cand 20 "$SHA" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$dscope" "$dir/c.json")" = false ] \
    || err "a path-selected (ready) run covered a manual run: a manual run needs the comprehensive set, the all-or-nothing rule still holds"
  EV=pull_request

  # 11. ci:full ON A DRAFT runs the FULL set (lv-super, 2026-12-03), so only a full candidate covers it.
  sc=$(scope_of true '["ci:full"]' "$FILES")
  grep -qx 'heavy=true' <<<"$sc" || err "a draft pull request labelled ci:full did not get the heavy set: the label must give the author the full proof from the PR's own run"
  fixture "$(cand 22 "$SHA" pull_request completed success "$NOW" "$dir/base")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a draft's base-only run covered a ci:full draft run"
  fixture "$(cand 23 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full")"
  [ "$(covered_of "$sc" "$dir/c.json")" = true ] || err "a full run did not cover a draft pull request labelled ci:full"
  [ "$(out_of "$sc" "$dir/c.json" | sed -n 's/^covered_tier=//p')" = full ] || err "the covering full run was not named tier full for a ci:full draft"

  # 12. a DOCS-ONLY run is covered by any code run of the same sha: the prose set is inside all of them.
  sc=$(scope_of false '[]' $'docs/guide.md\nREADME.md')
  fixture "$(cand 24 "$SHA" pull_request completed success "$NOW" "$dir/base")"
  [ "$(covered_of "$sc" "$dir/c.json")" = true ] || err "a code run did not cover a docs-only run (the prose set is part of every code run)"
  [ "$(out_of "$sc" "$dir/c.json" | sed -n 's/^covered_tier=//p')" = fast ] || err "a base-only covering run was not named tier fast"

  # 13. the invariants: a push is never a candidate, and a covered run never leaves a job switched on.
  fixture "$(cand 25 "$SHA" push completed success "$NOW" "$dir/full")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a push to main was used as the covering run: a push proves main, not the pull request's merge ref"
  fixture "$(cand 26 "$SHA" pull_request completed success "$NOW" "$dir/ready")"
  local line bad=''
  while read -r line; do
    case ${line%%=*} in full) ;; *) bad="$bad ${line%%=*}";; esac
  done < <(out_of "$(scope_of false '[]' "$FILES")" "$dir/c.json" | grep -E '^(code|heavy|multi|pgsrc|e2e|soak|soak30|cluster)=true$' || true)
  [ -z "$bad" ] || err "a covered run left a job switched on:$bad (every job that reads it would still run)"
  # one line per key: the map's keys and the emptied ones must not fight over a key in $GITHUB_OUTPUT
  local dup; dup=$(out_of "$(scope_of false '[]' "$FILES")" "$dir/c.json" | cut -d= -f1 | sort | uniq -d | paste -sd, -)
  [ -z "$dup" ] || err "the covered scope printed a key twice: $dup (GitHub reads one of them)"
  [ -n "$("$CELLS" --jobs full)" ] || err "the map printed no check names"

  # 14. no job of ci.yml can start on a covered run: every job either gates on a scope output (the
  #     covered scope comes back empty, which skips it) or carries the covered clause itself. A new job
  #     that forgets both would quietly spend its runners on a commit a green run already proved -- the
  #     exact waste this rule exists to stop, and nothing else would ever notice. Exempt: `scope` (it
  #     decides) and `ci ok` (the verdict, which must report either way) and `image`/`release` (a push to
  #     main or a tag runs them, and a push never short-circuits). The nightly's jobs (soak-smoke, the two
  #     advisory legs, report) left this file in #327, so they are nothing to gate here.
  local jid jneeds jif seen_job=''
  while IFS=$'\t' read -r jid jneeds jif; do
    seen_job=$seen_job$jid,
    case " scope ci-ok image release " in *" $jid "*) continue;; esac
    [ "$jif" != - ] || { err "ci.yml's job '$jid' has no if: -- a covered run cannot skip it"; continue; }
    case $jif in *covered*) ;; *needs.scope.outputs.*) ;; *)
      err "ci.yml's job '$jid' can start on a covered run: its if reads neither a scope output nor covered (gate it on the scope, or add && needs.scope.outputs.covered != 'true')" ;;
    esac
    case $jif in *covered*)
      case " $jneeds " in *scope*) ;; *) err "ci.yml's job '$jid' reads covered but does not need scope: the output would be empty and the job would run" ;; esac;;
    esac
  done < <(yml_jobs)
  [ -n "$seen_job" ] || err "the self-test read no job of ci.yml (the awk found none: a covered run goes unproven)"
  for jid in lint unit integration ci-ok scope soak-pr failover-async scan-image; do
    case ",$seen_job," in *",$jid,"*) ;; *) err "ci.yml's job '$jid' was not read by the self-test (renamed? a covered run would go unproven)";; esac
  done
  for jid in $NIGHTLY_JOBS; do
    case ",$seen_job," in *",$jid,"*) err "ci.yml has a '$jid' job again: the nightly's jobs are soak.yml's (#327), and a job here would need the cover gate this case checks";; esac
  done

  # 15. THE DRAFT PROVES THE READY RUN (the `ci:selected` label, owner 2026-12-06 "will it speed up
  #     ci/cd?"). A DRAFT pull request labelled ci:selected (or a `selected=true` dispatch) ran the
  #     PATH-SELECTED set on the head; when the lander marks the PR ready, the ready_for_review run is
  #     COVERED by that run, so ready costs ~1-2 min. But the reuse must never skip a required check that
  #     has no SUCCESS on the EXACT head: a red, missing or foreign-sha proof forces the ready run to run.
  sc=$(scope_of false '[]' "$FILES")   # the ready pull_request run's need (the path-selected set)
  # (a) a completed successful path-selected draft run on the head covers the ready run.
  fixture "$(cand 27 "$SHA" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = true ] || err "a completed successful ci:selected draft run on the head did not cover the ready run: marking ready should reuse it, not pay for a second full run"
  # (b) SAFETY: the same proof but MISSING one integration cell on the head does NOT cover -- a required
  #     check that never succeeded on the exact head must still run (ci-cover's all-or-nothing cover).
  fixture "$(cand 28 "$SHA" pull_request completed success "$NOW" "$dir/ready-nocells")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a path-selected draft run missing an integration cell covered the ready run: a required check would be skipped with no SUCCESS on the exact head"
  # (c) SAFETY: the same proof but FAILED does NOT cover.
  fixture "$(cand 29 "$SHA" pull_request completed failure "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a FAILED ci:selected draft run covered the ready run"
  # (d) SAFETY: the proof on ANOTHER sha does NOT cover -- success must be on the exact head.
  fixture "$(cand 30 "$OTHER" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a ci:selected draft run on another head sha covered the ready run: success must be on the exact head"
  # (e) the lander's `selected=true` dispatch (a workflow_dispatch of the path-selected set, no soak)
  #     covers the ready run just the same (ci-cover accepts a workflow_dispatch candidate).
  fixture "$(cand 32 "$SHA" workflow_dispatch completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = true ] || err "a selected=true dispatch of the path-selected set did not cover the ready run"

  # 16. A BASE-ONLY run NEVER wrongly covers a ci:selected run: the draft's earlier (pre-label) fast run
  #     is a completed successful pull_request run on the same head, but it ran no integration cell, so it
  #     must NOT cover the ci:selected run -- that run has to actually EXECUTE its path-selected cells, not
  #     be skipped because a base run sits on the head. (The exact-head success rule, seen from the side of
  #     the run being decided.) A full-or-ready candidate does cover it.
  sc=$(scope_of true '["ci:selected"]' "$FILES")   # the ci:selected draft run's need (heavy + cells)
  grep -qxF 'heavy=true' <<<"$sc" || err "the self-test's ci:selected scope did not get the heavy set (a base candidate would then wrongly cover it)"
  fixture "$(cand 33 "$SHA" pull_request completed success "$NOW" "$dir/base")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a base-only (fast) run on the head covered a ci:selected run: the selected run must EXECUTE its cells, not be skipped by a run that ran none"
  fixture "$(cand 34 "$SHA" pull_request completed success "$NOW" "$dir/ready")"
  [ "$(covered_of "$sc" "$dir/c.json")" = true ] || err "a completed successful path-selected run did not cover an identical ci:selected run on the same head"

  # 17. EVERY candidate on the head reaches the decision (#647, measured on PR #644 head 4d9cac0). This
  #     is the case that the LVS_COVER_JSON fixtures could never catch: it drives `candidates` itself,
  #     through the two replaced API calls. A head carries MORE than one run (the draft's pre-label base
  #     run and the `ci:selected` proof, newest-first from the API), and `candidates` used to fold them
  #     with `jq -n`, which never reads the input it is handed -- so `.` was null and the array kept only
  #     the LAST entry, the OLDEST run of the head: a base-only run that covers no ready run needing
  #     cells. The proof was invisible, nothing short-circuited, and the ready run re-ran the base jobs
  #     and the cells (15-25 min where ~1-2 min was promised).
  sc=$(scope_of false '[]' "$FILES")
  runs_fixture "$(runrec 40 "$SHA" workflow_dispatch "$NOW")" \
               "$(runrec 41 "$SHA" pull_request "$NOW")"      # newest first, as the API lists them
  jobs_fixture 40 "$dir/ready"                                # the ci:selected proof: base + the cells
  jobs_fixture 41 "$dir/base"                                 # the draft's earlier, pre-label fast run
  local ids; ids=$(cands_api | jq -r '.[].id' | paste -sd, -)
  [ "$ids" = "40,41" ] || err "candidates() gave [$ids] for two runs of the head: every run of the list must reach the decision (#647: this loop folded them with \`jq -n\` and kept only the last, so the covering proof never arrived)"
  [ "$(out_of_api "$sc" | sed -n 's/^covered=//p')" = true ] \
    || err "a head with a green path-selected run and an older base-only run did not cover the ready run: with the whole list reaching decide the newest covering run must short-circuit it (#647)"
  [ "$(out_of_api "$sc" | sed -n 's/^covered_by=//p')" = 40 ] \
    || err "the ready run was covered by a run other than the newest path-selected one on the head"
  # the loop still drops what the rule drops from the list: THIS run (its own verdict is not evidence).
  # A run of another head sha is filtered by the API call, which a fixture replaces, so decide keeps
  # checking the sha too (case 5) -- here it is the same offline loop, so both halves are covered.
  runs_fixture "$(runrec "$RUN" "$SHA" pull_request "$NOW")" "$(runrec 42 "$OTHER" pull_request "$NOW")"
  jobs_fixture "$RUN" "$dir/ready"; jobs_fixture 42 "$dir/ready"
  ids=$(cands_api | jq -r '.[].id' | paste -sd, -)
  [ "$ids" = "42" ] || err "candidates() returned [$ids] instead of dropping this run (${RUN}) from the list: a run is never its own proof"
  [ "$(out_of_api "$sc" | sed -n 's/^covered=//p')" = false ] \
    || err "decide took a candidate on ANOTHER head sha: the SUCCESS must be on the exact head"

  # 18. THE BASE JOBS ARE COVERED PER CHECK (#647). A ready run that still owes its cells takes nothing
  #     from a base-only run of the same head as a WHOLE-RUN cover -- but the six cheap base jobs have
  #     their SUCCESS check-run right there, so `base_covered` skips exactly those and the run keeps
  #     every other key the map gave it. This is the measured #644 shape seen from the proof's side: the
  #     `ci:selected` run of a head whose draft already ran lint, helm, supply-chain, library shape and
  #     the two feature builds does not run them a second time.
  sc=$(scope_of false '[]' "$FILES")
  grep -qxF 'code=true' <<<"$sc" || err "the self-test's ready scope is not a code run: the base cases would prove nothing"
  [ "$(printf '%s\n' "$(base_need <<<"$sc")" | grep -cv '^$')" = 6 ] \
    || err "base_need did not print the six cheap base jobs of this run: $(base_need <<<"$sc" | paste -sd, -)"
  grep -qE '^(build test binaries|unit tests|run scope|ci ok)$' <<<"$(base_need <<<"$sc")" \
    && err "base_need asks about a job every run must execute itself: the cells and unit tests download THIS run's test-bins artifact, so skipping the build would fail them"
  fixture "$(cand 43 "$SHA" pull_request completed success "$NOW" "$dir/base")"
  cov=$(out_of "$sc" "$dir/c.json")
  [ "$(sed -n 's/^covered=//p' <<<"$cov")" = false ] \
    || err "a base-only run covered a ready run that still owes its cells (case 6's all-or-nothing rule, kept on purpose)"
  [ "$(sed -n 's/^base_covered=//p' <<<"$cov")" = true ] \
    || err "the six cheap base jobs were NOT covered by a completed successful run of this head that has all six SUCCESS check-runs: #647 is exactly this -- the ready run of a proven head paid 15-25 min for lint, helm, supply-chain, library shape and the two feature builds again"
  [ "$(sed -n 's/^base_covered_by=//p' <<<"$cov")" = 43 ] \
    || err "the base cover did not name the run whose SUCCESS check-runs it used (the job summary must be able to point at the proof)"
  grep -qx 'code=true' <<<"$cov" || err "the base cover emptied code: a run only relieved of its base jobs must still build and run"
  grep -qx 'heavy=true' <<<"$cov" || err "the base cover emptied heavy: it may skip six jobs, never the heavy set the map selected"
  grep -qxE 'cells=\[.+\]' <<<"$cov" || err "the base cover emptied the integration matrix: cells a base-only run never ran would report SKIPPED with no SUCCESS on the head"
  local bdup; bdup=$(printf '%s\n' "$cov" | cut -d= -f1 | sort | uniq -d | paste -sd, -)
  [ -z "$bdup" ] || err "the base-covered scope printed a key twice: $bdup (GitHub reads one of them)"

  # 19. SAFETY: one base check with no SUCCESS on the exact head leaves the WHOLE group running. The
  #     group is skipped on the evidence of every one of its checks, so a proof that never ran
  #     `library shape (--no-default-features)` -- the job that builds the shape lazy-wire-fire compiles
  #     -- cannot let any of the six off, rather than skipping five and quietly losing one.
  fixture "$(cand 44 "$SHA" pull_request completed success "$NOW" "$dir/base-no-shape")"
  cov=$(out_of "$sc" "$dir/c.json")
  [ "$(sed -n 's/^base_covered=//p' <<<"$cov")" = false ] \
    || err "a base job was skipped with no SUCCESS check-run on the exact head: the proof lacks \`library shape (--no-default-features)\`, and #647's rule is that a check without its own SUCCESS on the head is never skipped"
  [ "$(sed -n 's/^covered=//p' <<<"$cov")" = false ] || err "a base-only run missing a check covered the ready run"

  # 20. SAFETY: a RED (or in-progress) proof covers no base job either -- a check-run of a run that did
  #     not finish green is not the evidence the rule reads (the same filter the whole-run cover uses).
  fixture "$(cand 45 "$SHA" pull_request completed failure "$NOW" "$dir/base")"
  [ "$(base_covered_of "$sc" "$dir/c.json")" = false ] \
    || err "a FAILED same-sha run covered the base jobs: only a completed successful run of this workflow carries the evidence"
  fixture "$(cand 46 "$SHA" pull_request in_progress "" "$NOW" "$dir/base")"
  [ "$(base_covered_of "$sc" "$dir/c.json")" = false ] \
    || err "an IN-PROGRESS same-sha run covered the base jobs: it can still go red"
  fixture "$(cand 47 "$OTHER" pull_request completed success "$NOW" "$dir/base")"
  [ "$(base_covered_of "$sc" "$dir/c.json")" = false ] \
    || err "a run on ANOTHER head sha covered the base jobs: the SUCCESS must be on the exact head"

  # 21. THE GATES of the base cover are wired in ci.yml, and wired the right way round (#647). The six
  #     jobs the group can skip must all read `base_covered`, or a head with the evidence pays for them
  #     again -- the exact waste this rule exists to stop, invisible to every other test. The two jobs
  #     whose artifact this run's own jobs download must NEVER read it: skipping them fails the cell
  #     instead of saving it. And `ci ok` must relax its must-list exactly when the group is covered, or
  #     it would fail its own run for a job that skipped on evidence.
  local bad=''
  while IFS=$'\t' read -r jid jneeds jif; do
    case " lint helm deny features nodefault " in *" $jid "*)
      case $jif in *base_covered*) ;; *) bad="$bad $jid";; esac;;
    esac
    case " build-tests unit " in *" $jid "*)
      case $jif in *base_covered*) bad="$bad $jid(must-not-skip)";; esac;;
    esac
  done < <(yml_jobs)
  [ -z "$bad" ] || err "ci.yml's base-job gates are wrong:$bad (the six cheap base jobs must read needs.scope.outputs.base_covered; 'build test binaries' and 'unit tests' must not -- the cells and unit tests download this run's own test-bins artifact)"
  grep -qF 'base_covered: ${{ steps.s.outputs.base_covered }}' .github/workflows/ci.yml \
    || err "the scope job publishes no base_covered output: every job that reads it would see an empty string and run"
  for v in 'BASE_COVERED: ${{ needs.scope.outputs.base_covered }}' \
           'BASE_COVERED_BY: ${{ needs.scope.outputs.base_covered_by }}' \
           'BASE_COVERED_URL: ${{ needs.scope.outputs.base_covered_url }}'; do
    grep -qF "$v" .github/workflows/ci.yml \
      || err "ci ok does not export $v: the #647 line of its summary names the run that proved the base jobs, and it cannot name a run it does not read"
  done
  grep -qF '[ "$BASE_COVERED" != true ] || [ "$COVERED" = true ] || must="scope unit"' .github/workflows/ci.yml \
    || err "ci ok's must-list is not relaxed on a base-covered run the guarded way (a base-covered run must still demand scope and unit and nothing else; a FULLY covered run must keep scope alone, because 'unit tests' skips with the cover)"

  # 22. `ci ok`'s MUST-LIST is exactly what a run of that cover shape EXECUTED (#654, the guard's finding
  #     on #647's commit). `decide` sets base_covered=true on EVERY whole-run cover -- the covering run
  #     proved the base check-runs along with the rest of the set -- and `unit tests` skips when
  #     covered=true, so the relaxation #647 added, applied to a FULLY covered run as well, demanded
  #     SUCCESS from a job the cover had skipped: `ci ok` was red on the covered fast path, the ~1-2 min
  #     run #615 exists for and the path every other case here only reads. Case 21 pins the literal, which
  #     a rewording slips past; this case DRIVES the step. It EXTRACTS ci ok's own verdict script from
  #     ci.yml -- its first line (`jq -r 'to_entries[] ...' | tee results.txt`) through its `exit "$rc"` --
  #     ANCHORED to the `ci-ok` job, never by the first match in the file (both anchors are lines any
  #     step of this workflow can contain; see ok_step_bounds), and runs it over a `needs` fixture built
  #     from ci.yml's own `needs:` list for the `ci-ok` job: the named jobs report success, every other
  #     job `skipped`, which is the shape of a run that executed exactly its must-list. Each shape is
  #     driven twice: once as it happens (must pass, with no `::error::` anywhere in the step's output)
  #     and once with one required check missing from the successes (must fail, naming that job). Break
  #     the `COVERED` guard on the third `must=` line and the (covered=true, base_covered=true) shape
  #     fails here on both counts.
  local okdir="$dir/ci-ok" oksrc="$dir/ci-ok/ci-ok.sh"
  mkdir -p "$okdir"
  # ok_step_bounds <ci.yml> -> "<tee line>\t<exit line>\t<step name>", the two anchors of the verdict
  # step, searched for INSIDE the `ci-ok` job and FORWARD only. The anchor is the job id (the same
  # `ci-ok` id the needs fixture is read by below), not the first match in the file: `exit "$rc"` and
  # even `tee results.txt` are lines any step of a 4 800-line workflow can contain, and reading the
  # first match made this case depend on where some other PR happened to put such a line. #588 added a
  # step to the job ABOVE `ci ok` whose run ends in `rc=${PIPESTATUS[0]} … exit "$rc"`, ~1 230 lines
  # before the verdict step: `ok_to` landed before `ok_from`, no step was extracted at all, and every
  # assertion below then read an absent file (0 job results, exit 127). What the step IS is pinned by
  # content, not by its name, so rewording the step name stays fine.
  # One action block, all conditions inside it: mawk reads a `/regex/` pattern that FOLLOWS an action
  # block as a division and the rule silently never fires, so a `/- name:/`-style rule there is a trap.
  ok_step_bounds() {
    awk '
      /^  ci-ok:[[:space:]]*$/ { injob = 1; next }
      injob && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ { exit }   # the next job: the verdict step is behind us
      !injob { next }
      {
        line = $0; sub(/^[[:space:]]+/, "", line)
        if (index(line, "- name: ") == 1) step = line
        if (!from && index(line, "tee results.txt")) { from = NR; okstep = step }
        if (from && !to && line == "exit \"$rc\"") to = NR
      }
      END { if (from && to) print from "\t" to "\t" (okstep == "" ? "?" : okstep) }' "$1"
  }
  # ok_step_text <ci.yml> -> that step's own lines, dedented (empty when the step is not found)
  ok_step_text() {
    local b from to
    b=$(ok_step_bounds "$1")
    IFS=$'\t' read -r from to _ <<<"$b"
    if [ -z "$from" ] || [ -z "$to" ] || [ "$to" -le "$from" ]; then echo ''; return; fi
    sed -n "${from},$(( to - 1 ))p" "$1" | sed -e 's/^[[:space:]]*//'
  }
  local ok_bounds ok_from ok_to ok_step
  ok_bounds=$(ok_step_bounds .github/workflows/ci.yml)
  IFS=$'\t' read -r ok_from ok_to ok_step <<<"$ok_bounds"
  # the step name goes into the two error messages below inside double quotes: no quote, backtick or
  # dollar can survive into it, or a step named that way would run a command here (\047 is a quote)
  ok_step=$(printf '%s' "$ok_step" | tr -d '`$"'$'\047''\\')
  if [ -n "$ok_from" ] && [ -n "$ok_to" ] && [ "$ok_to" -gt "$ok_from" ]; then
    sed -n "${ok_from},$(( ok_to - 1 ))p" .github/workflows/ci.yml | sed -e 's/^[[:space:]]*//' > "$oksrc"
    cat >> "$oksrc" <<TAIL
# the self-test's tail, not ci.yml's: report the must-list the step settled on, then its own verdict
echo "MUST=[\$must]" > "\$LV_OK_MUST"
exit "\$rc"
TAIL
  else
    err "case 22 could not find ci ok's verdict step in ci.yml (the 'tee results.txt' line through the 'exit \"\$rc\"' after it, inside the ci-ok job; it settled on step '${ok_step:-<none>}'): the must-list would go undriven"
  fi
  local pat
  for pat in 'must="scope lint unit"' '[ "$COVERED" != true ] || must="scope"' 'while read -r job result' \
             'done < results.txt' 'GITHUB_STEP_SUMMARY'; do
    grep -qF "$pat" "$oksrc" 2>/dev/null \
      || err "the extracted ci ok step does not contain '$pat': case 22 is driving something other than the verdict step"
  done
  # The #588 red, pinned: a step ABOVE `ci ok` whose run ends in `exit "$rc"` must not move the anchors.
  # The fixture is ci.yml with such a step appended to the job before `ci ok`, exactly the shape of a PR
  # that adds a guarded test step anywhere in the workflow. Compared is the step the extractor settles
  # on, not the line numbers: the fixture shifts every later line by the four it inserts.
  local ok_decoy="$dir/ci.yml.decoy" ok_decoy_text ok_real_text
  awk '
      /^  ci-ok:[[:space:]]*$/ {
        if (!inserted) {
          print "      - name: decoy step of the job above ci ok"
          print "        run: |"
          print "          rc=0"
          print "          exit \"$rc\""
          inserted = 1 } }
      { print }' .github/workflows/ci.yml > "$ok_decoy"
  ok_decoy_text=$(ok_step_text "$ok_decoy")
  ok_real_text=$(ok_step_text .github/workflows/ci.yml)
  [ -n "$ok_real_text" ] && [ "$ok_decoy_text" = "$ok_real_text" ] \
    || err "case 22's extractor is not anchored to the ci-ok job: a step above \`ci ok\` that ends with 'exit \"\$rc\"' changed the step it extracts (it settled on '$ok_step'), the way #588 lost its verdict step"
  # the job ids the step reads: `ci ok`'s own `needs:` list, the same set `to_entries` walks there.
  local okneeds="$dir/ci-ok-needs" okn
  yml_jobs | awk -F'\t' '$1 == "ci-ok" { print $2 }' | tr -d '[]' | tr ',' '\n' \
    | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' | grep -v '^$' > "$okneeds"
  for jid in scope lint unit build-tests; do
    grep -qx "$jid" "$okneeds" \
      || err "ci ok's needs list does not name '$jid' (it reads: '$(paste -sd, - < "$okneeds" 2>/dev/null)'): the fixtures would not be a run's real job list"
  done
  okn=$(grep -c . "$okneeds" || true)

  # ok_case <shape> <covered> <base-covered> <expect-must> <expect-rc> <expect-error|-> [success-job]...
  #   the named jobs succeed, every other job of `ci ok`'s needs reports skipped.
  ok_case() {
    local shape=$1 cov=$2 bcv=$3 want_must=$4 want_rc=$5 want_err=$6; shift 6
    local jobs needs okrc='' out got sum nres=0
    jobs=$(while read -r jid; do
             case " $* " in *" $jid "*) printf '%s success\n' "$jid";; *) printf '%s skipped\n' "$jid";; esac
           done < "$okneeds")
    needs=$(printf '%s\n' "$jobs" | jq -Rsc '[split("\n")[] | select(. != "") | split(" ")
                       | {key: .[0], value: {result: .[1]}}] | from_entries')
    rm -f "$okdir/results.txt" "$okdir/must.txt" "$okdir/summary.md"
    out=$(cd "$okdir" && COVERED=$cov BASE_COVERED=$bcv NEEDS="$needs" \
            COVERED_BY=99 COVERED_TIER=ready COVERED_URL=https://github.com/o/r/actions/runs/99 \
            BASE_COVERED_BY=99 BASE_COVERED_URL=https://github.com/o/r/actions/runs/99 \
            GITHUB_STEP_SUMMARY="$okdir/summary.md" LV_OK_MUST="$okdir/must.txt" \
            bash ci-ok.sh 2>&1) || okrc=$?
    [ -n "$okrc" ] || okrc=0
    # an empty fixture would pass every assertion below by reading no job at all
    if [ -f "$okdir/results.txt" ]; then nres=$(wc -l < "$okdir/results.txt"); fi
    [ "$nres" = "$okn" ] \
      || err "on the $shape, ci ok's step read $nres job result(s) instead of $okn: the needs fixture never reached its jq, so nothing was checked"
    if [ "$okrc" != "$want_rc" ]; then
      err "on the $shape, ci ok exited $okrc (expected $want_rc) with [${*:-nothing}] succeeded and the other $(( okn - $# )) jobs skipped"
      printf '%s\n' "$out" | sed -e 's/^/        ci ok: /' >&2
    fi
    got=$(cat "$okdir/must.txt" 2>/dev/null || echo '<unset>')
    [ "$got" = "MUST=[$want_must]" ] \
      || err "on the $shape, ci ok's must-list is ${got#MUST=} (expected [$want_must]): it would demand a job that did not run, or let a gate that must run go unproven"
    case $want_err in
      -) case $out in *'::error::'*) err "on the $shape, ci ok reported an error although exactly its must-list succeeded: $out";; esac;;
      *) case $out in *"$want_err"*) ;; *) err "on the $shape, ci ok failed without naming the missing check (expected '$want_err'): $out";; esac;;
    esac
    sum=$(cat "$okdir/summary.md" 2>/dev/null || echo '')
    if [ "$cov" = true ]; then
      grep -q '^Covered:' <<<"$sum" || err "on the $shape, ci ok's summary did not name the covering run"
    elif [ "$bcv" = true ]; then
      grep -q '^Base jobs covered:' <<<"$sum" || err "on the $shape, ci ok's summary did not name the run that proved the base jobs"
      if grep -q '^Covered:' <<<"$sum"; then err "on the $shape, ci ok's summary claimed a whole-run cover the run never had"; fi
    else
      if grep -qE '^(Covered:|Base jobs covered:)' <<<"$sum"; then err "on the $shape, ci ok's summary claimed a cover this run never had"; fi
    fi
    return 0
  }

  # an ordinary run: the three gates ran here, so all three are demanded.
  ok_case 'ordinary run (covered=false, base_covered=false)' false false 'scope lint unit' 0 - scope lint unit
  ok_case 'ordinary run whose unit tests did not succeed' false false 'scope lint unit' 1 \
          'unit is skipped: it must succeed in every run' scope lint
  # #647's shape: the six cheap base jobs skipped on this head's own SUCCESS check-runs, so `lint` is not
  # demanded; `unit tests` is -- it runs from this run's own test-bins artifact.
  ok_case 'base-covered run (covered=false, base_covered=true)' false true 'scope unit' 0 - scope unit
  ok_case 'base-covered run whose unit tests did not succeed' false true 'scope unit' 1 \
          'unit is skipped: it must succeed in every run' scope
  # THE REGRESSION (#654): a FULLY covered run. base_covered is true here too, and `unit tests` skipped
  # with the cover, so the must-list is `scope` alone: the only job the run executed.
  ok_case 'fully covered run (covered=true, base_covered=true)' true true 'scope' 0 - scope
  ok_case 'fully covered run whose scope did not succeed' true true 'scope' 1 \
          'scope is skipped: it must succeed in every run'
  # and the shape decide() prints when the run's base group was empty (base_need empty leaves
  # base_covered=false under a whole-run cover): the same `scope`-only list.
  ok_case 'covered run with no base job to cover (covered=true, base_covered=false)' true false 'scope' 0 - scope

  # ---- THE UNION OVER EVERY CANDIDATE OF THE HEAD (#790) --------------------------------------------
  # PR #790's head d3bfd98b: a draft's base run carried `lint`, `helm`, `supply-chain`, `library shape`
  # and the two `optional features`, the `ci:selected` dispatch carried the path-selected cells and had
  # SKIPPED those base jobs on #647's `base_covered`. Neither run covers a ready run alone; TOGETHER they
  # prove every check it needs. Before this change the ready run re-ran 33 jobs for over an hour anyway.
  grep -v '^$' "$dir/ready" | LC_ALL=C sort -u > "$dir/ready.u"
  grep -v '^$' "$dir/base"  | LC_ALL=C sort -u > "$dir/base.u"
  LC_ALL=C comm -23 "$dir/ready.u" "$dir/base.u" > "$dir/nonbase"   # integration + cluster + soak (the cells side)
  grep -v '^helm chart' "$dir/base" > "$dir/base-no-helm"           # base minus one base-only check
  # fat <out> <mod>: the lines of the comprehensive set whose 1-based index %3 == <mod>, padded to 60
  # distinct filler names (in no need set) so each candidate is a heavy 60-job payload.
  fat() {
    local out=$1 mod=$2 n=0 l i
    : > "$out"
    while IFS= read -r l; do
      [ -n "$l" ] || continue
      n=$(( n + 1 ))
      if [ $(( (n - 1) % 3 )) -eq "$mod" ]; then printf '%s\n' "$l" >> "$out"; fi
    done < "$dir/full"
    i=0
    while [ "$(grep -c . "$out" || true)" -lt 60 ]; do printf 'stress filler (%d)\n' "$i" >> "$out"; i=$(( i + 1 )); done
  }
  local fscope='units=full
code=true
heavy=true
full=true
cells=[]
pg=full
multi=true
pgsrc=true
e2e=true
soak=true
soak30=false
cluster=true'

  # 23. THE UNION COVERS THE READY RUN, and names every run it used (newest first). First the pre-change
  #     red: NEITHER run covers the ready run on its own (the single-candidate path), so this is exactly
  #     the case the old one-run rule left uncovered; then the two green runs of the head together do.
  sc=$(scope_of false '[]' "$FILES")   # the ready run's need: the base jobs + the path-selected set
  grep -qxF 'code=true' <<<"$sc" || err "the union cases run on a non-code scope: they would prove nothing"
  fixture "$(cand 60 "$SHA" pull_request completed success "$AGO3" "$dir/base")"
  [ "$(BASE_DATE_OVERRIDE=$AGOBASE covered_of "$sc" "$dir/c.json")" = false ] \
    || err "the base run alone covered a ready run that still owes its cells (case 6's rule, kept on purpose)"
  fixture "$(cand 61 "$SHA" workflow_dispatch completed success "$NOW" "$dir/nonbase")"
  [ "$(BASE_DATE_OVERRIDE=$AGOBASE covered_of "$sc" "$dir/c.json")" = false ] \
    || err "the cells-only run alone covered the ready run: it ran none of the cheap base jobs"
  fixture "$(cand 60 "$SHA" pull_request completed success "$AGO3" "$dir/base")" \
          "$(cand 61 "$SHA" workflow_dispatch completed success "$NOW" "$dir/nonbase")"
  cov=$(BASE_DATE_OVERRIDE=$AGOBASE out_of "$sc" "$dir/c.json")
  [ "$(sed -n 's/^covered=//p' <<<"$cov")" = true ] \
    || err "#790: the draft's base run and the ci:selected dispatch did NOT cover the ready run TOGETHER, although every check it needs has a SUCCESS on the exact head -- the ready run would re-run 33 jobs for over an hour (this is the #790 bug)"
  [ "$(sed -n 's/^covered_by=//p' <<<"$cov")" = "61,60" ] \
    || err "#790: the union cover did not name EVERY run it used, newest first (expected 61,60, got [$(sed -n 's/^covered_by=//p' <<<"$cov")])"
  [ "$(sed -n 's/^covered_url=//p' <<<"$cov")" = "https://github.com/o/r/actions/runs/61" ] \
    || err "#790: covered_url did not link the newest run of the union (expected the run 61 url)"
  [ "$(sed -n 's/^covered_tier=//p' <<<"$cov")" = ready ] \
    || err "#790: the union of a base run and the path-selected cells was not named tier ready"

  # 24. SAFETY: a check NO candidate ever passed (here `helm chart` in neither run) keeps the WHOLE set
  #     running -- the union is still short of it, so a required check is never skipped without a SUCCESS.
  fixture "$(cand 70 "$SHA" pull_request completed success "$AGO3" "$dir/base-no-helm")" \
          "$(cand 71 "$SHA" workflow_dispatch completed success "$NOW" "$dir/nonbase")"
  [ "$(BASE_DATE_OVERRIDE=$AGOBASE covered_of "$sc" "$dir/c.json")" = false ] \
    || err "#790: the union covered the ready run although NO candidate ever passed \`helm chart\` -- a check with no SUCCESS on the head is never skipped"

  # 25. SAFETY: a check whose ONLY success sits in a run that did NOT finish green proves nothing -- the
  #     cells are green only in a FAILED dispatch, which never enters the union, so the ready run runs them.
  fixture "$(cand 72 "$SHA" pull_request completed success "$AGO3" "$dir/base")" \
          "$(cand 73 "$SHA" workflow_dispatch completed failure "$NOW" "$dir/nonbase")"
  [ "$(BASE_DATE_OVERRIDE=$AGOBASE covered_of "$sc" "$dir/c.json")" = false ] \
    || err "#790: a check green only in a FAILED run covered the ready run -- a run that did not finish green contributes no check to the union"

  # 26. SAFETY: a check whose only success sits on ANOTHER head sha proves nothing about THIS head -- the
  #     cells are green only on a foreign sha, so the ready run still executes them here.
  fixture "$(cand 74 "$SHA" pull_request completed success "$AGO3" "$dir/base")" \
          "$(cand 75 "$OTHER" workflow_dispatch completed success "$NOW" "$dir/nonbase")"
  [ "$(BASE_DATE_OVERRIDE=$AGOBASE covered_of "$sc" "$dir/c.json")" = false ] \
    || err "#790: a check green only on another head sha covered the ready run -- success must be on the exact head"

  # 27. THE UNION AT VOLUME (3 candidates of 60 jobs each), through the candidate loop itself. Three green
  #     runs of the head, 60 passed jobs each, NONE covering the comprehensive set on its own -- the union
  #     must still prove it. This drives `candidates` (out_of_api), not the LVS_COVER_JSON shortcut, and it
  #     runs under lv-super's ulimit cap: the first try's jq program ate 6.6 GiB building exactly this
  #     union in jq; the shell split must not.
  EV=workflow_dispatch
  fat "$dir/fat3" 0; fat "$dir/fat2" 1; fat "$dir/fat1" 2
  [ "$(wc -l < "$dir/fat1")" = 60 ] && [ "$(wc -l < "$dir/fat2")" = 60 ] && [ "$(wc -l < "$dir/fat3")" = 60 ] \
    || err "#790 stress: the fat fixtures are not 60 jobs each ($(wc -l < "$dir/fat1")/$(wc -l < "$dir/fat2")/$(wc -l < "$dir/fat3"))"
  runs_fixture "$(runrec 53 "$SHA" workflow_dispatch "$NOW")" \
               "$(runrec 52 "$SHA" workflow_dispatch "$AGO2")" \
               "$(runrec 51 "$SHA" workflow_dispatch "$AGO3")"
  jobs_fixture 53 "$dir/fat1"; jobs_fixture 52 "$dir/fat2"; jobs_fixture 51 "$dir/fat3"
  cov=$(BASE_DATE_OVERRIDE=$AGOBASE out_of_api "$fscope")
  [ "$(sed -n 's/^covered=//p' <<<"$cov")" = true ] \
    || err "#790 stress: three green runs of 60 jobs each did not cover the comprehensive set TOGETHER (the union path over the real candidate loop)"
  [ "$(sed -n 's/^covered_by=//p' <<<"$cov")" = "53,52,51" ] \
    || err "#790 stress: the union over three runs did not name every run newest-first (expected 53,52,51, got [$(sed -n 's/^covered_by=//p' <<<"$cov")])"
  [ "$(sed -n 's/^covered_tier=//p' <<<"$cov")" = full ] \
    || err "#790 stress: the union of three runs that together ran the comprehensive set was not named tier full"
  EV=pull_request

  [ $rc = 0 ] && echo "ci-cover self-test: ok (27 cases: covered by tier / not by tier / failed run / in-progress / another sha / one check short / itself / stale and moved base / main push and nightly / a manual run owns no nightly check and a PR's full run covers it (#327) / ci:full on a draft / docs-only / a push as candidate / every ci.yml job gated / a ci:selected draft covers the ready run and a red-or-missing or foreign-sha proof does not / a base run never covers a ci:selected run / every candidate of the head reaches the decision (#647) / the six base jobs covered per check while the cells still run / one base check short covers nothing / a red-or-in-progress-or-foreign proof covers nothing / the ci.yml base gates / ci ok's must-list over all three cover shapes, driven over ci.yml's own step (#654) / the #790 UNION: two green runs of the head cover the ready run together and every run used is named, while a check missing from every candidate, green only in a failed run, or green only on another sha covers nothing, and three fat candidates of 60 jobs each cover the comprehensive set through the candidate loop)"
  return $rc
}

case ${1:-} in
  --decide) shift; decide;;
  --needed) shift; current_need;;
  --base-need) shift; base_need;;
  --candidates) shift; candidates;;
  --self-test) shift; self_test;;
  *) sed -n '2,49p' "$0" >&2; exit 2;;
esac
