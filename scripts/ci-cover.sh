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
#                                      env: EVENT, SHA, RUN, REPO, BASE_SHA, LONG_SOAK, GH_TOKEN.
#                                      Prints the FINAL scope output lines: the same keys plus
#                                      `covered=true|false` (+ covered_by/covered_tier/covered_url),
#                                      with the run keys emptied when a completed successful run on
#                                      this head sha already proved this run's checks.
#   scripts/ci-cover.sh --needed       stdin: the same scope lines -> the check names this run must
#                                      pass, one per line (its proof set: what it runs and what `ci ok`
#                                      requires of it). `--decide` compares a candidate against this.
#   scripts/ci-cover.sh --candidates   the candidate runs the API gives, as JSON (debug; what --decide
#                                      reads; LVS_COVER_JSON replaces the API call in the self-test)
#   scripts/ci-cover.sh --self-test    the whole rule on fixtures, no network: covered / not covered by
#                                      tier, a failed run, an in-progress run, another sha, one check
#                                      short, the run itself, a stale run, a moved base, a main push,
#                                      the nightly, ci:full on a draft (it runs the full set, so only a
#                                      full run covers it), a ci:selected draft run covering the ready
#                                      run (and a red / missing / foreign-sha proof NOT covering it), and
#                                      a base-only run NOT covering a ci:selected run (its cells must run)
#
# THE RULE, exactly:
#   * a candidate is a run of THIS workflow (ci.yml) with head_sha == this run's head sha, status
#     completed, conclusion success, event pull_request or workflow_dispatch, and not this run. A push
#     to main is not a candidate: it proves main's tree, not the pull request's merge ref.
#   * it covers when EVERY check this run must pass is among the checks that PASSED in it -- so a
#     candidate that ran more than this run needs (a full run covering a fast one) covers, and one
#     that ran less does not. The tiers order as full >= ready >= fast, as lv-super's task states them,
#     and `workflow_dispatch` and a `ci:full` pull request's run are `full`.
#   * in-progress and queued runs never cover (they can still go red), and neither does a failed one.
#   * a run older than LV_COVER_MAX_AGE_HOURS (24) never covers, and neither does one that started
#     before this PR's base commit existed: both proved an OLDER merge base, and main has moved.
#   * a manual run (workflow_dispatch) needs the 30-minute soak in its proof set, because that soak is
#     a manual run's alone (scripts/ci-cells.sh rule 6): a pull request's run, which never starts it,
#     can never cover a manual run.
#   * a push to main or v* and the nightly (schedule / workflow_call) never short-circuit: they are the
#     proof of main, and they run their set every time.
#   * THE DRAFT PROVES THE READY RUN (owner 2026-12-06 "will it speed up ci/cd?"): a DRAFT pull request
#     labelled `ci:selected` (scripts/ci-cells.sh scope) or a `selected=true` dispatch runs the path-
#     selected required set on the head, so its check-runs sit there. When the lander marks the PR ready,
#     the ready_for_review run finds that completed successful pull_request/workflow_dispatch run of the
#     SAME head sha as a candidate and is COVERED by it -- ready costs the two cheap jobs (scope + `ci ok`)
#     instead of the path-selected set again. This is the same all-or-nothing rule, not a per-check one:
#     the ready run is skipped ONLY when a single green run on the exact head passed EVERY check it needs;
#     any red, pending or missing check, or a proof on a different sha, forces the ready run to run. So no
#     required check is ever skipped without a SUCCESS on the exact head (self_test cases 15-16).
#   * nothing here weakens what a landing needs: the covering run is a green run of this workflow on
#     the exact head sha, which is the proof lv-super's landing pass already reads (tmp/lvs-land-ready.sh).
set -euo pipefail
cd "$(dirname "$0")/.."

CELLS=scripts/ci-cells.sh
MAX_AGE_HOURS=${LV_COVER_MAX_AGE_HOURS:-24}   # a run older than this proved an older merge base
WORKFLOW_NAME=ci                              # ci.yml's `name:`

die() { echo "ci-cover: $*" >&2; exit 2; }

key() { sed -n "s/^$1=//p"; }   # one key of the scope lines on stdin

# ---- the proof set ---------------------------------------------------------------------------------
# What a run of one tier must pass: the check names the map gives that tier (`ci-cells.sh --jobs`, the
# same names `ci ok` reads), plus the jobs only a manual run gets. A docs-only run gets the prose set
# and a draft the base set, exactly as ci.yml gates them.
#   proof_set <units> <code> <heavy> <soak30> <long_soak>
proof_set() {
  local units=$1 code=$2 heavy=$3 soak30=$4 long_soak=$5
  if [ "$code" != true ]; then "$CELLS" --jobs none
  elif [ "$heavy" != true ]; then "$CELLS" --jobs base
  else "$CELLS" --jobs $units; fi
  # The 30-minute smoke is the nightly's and a manual run's, never a pull request's (ci-cells rule 6),
  # so it belongs to a manual run's proof set and to no other run's.
  if [ "$soak30" = true ]; then "$CELLS" --soak30-names; fi
  # The two advisory cluster legs run on a manual run only with the box checked (and on the nightly).
  if [ "$long_soak" = true ]; then "$CELLS" --names gr84-mp galera114-rsu; fi
}

# the checks only a manual run (or the nightly) ever runs: the 30-minute smoke and, with the box
# checked, the two advisory cluster legs. They are what a pull request's run can NEVER be short of for
# a manual run: no pull request starts them (scripts/ci-cells.sh rule 6).
manual_only() { { "$CELLS" --soak30-names; "$CELLS" --names gr84-mp galera114-rsu; } | sort -u; }

# the proof set of the run whose scope lines are on stdin
current_need() {
  local scope; scope=$(cat)
  proof_set "$(key units <<<"$scope")" "$(key code <<<"$scope")" "$(key heavy <<<"$scope")" \
            "$(key soak30 <<<"$scope")" "${LONG_SOAK:-false}"
}

# the names a COMPREHENSIVE run legitimately does not have: this run needs them and `--jobs full` does
# not list them, because the map replaces them (`groups` replaces `lts` and `slow`, `chaos` replaces
# `chaos2`: scripts/ci-cells.sh normalize). The whole mysql and mariadb group cells prove what those
# narrower cells prove, so a full run still covers them. The manual run's own checks are taken out of
# this set: a candidate is never excused for missing the 30-minute soak.
#   dropped_by_full <need>
dropped_by_full() {
  comm -23 <(printf '%s\n' "$1" | grep -v '^$' | sort -u) \
           <(printf '%s\n' "$("$CELLS" --jobs full)" | grep -v '^$' | sort -u) \
           | comm -23 - <(manual_only)
}

# ---- the candidates --------------------------------------------------------------------------------
# The runs of this workflow on this head sha, as one JSON array; each entry is the API's run object
# plus `jobs`: the names of the jobs that PASSED in it. The status/conclusion filter is here (to keep
# the job calls few) and again in decide (so the self-test really tests it).
candidates() {
  local repo=${REPO:-${GITHUB_REPOSITORY:-}} sha=${SHA:-}
  if [ -n "${LVS_COVER_JSON:-}" ]; then jq -c 'if type == "array" then . else [.] end' "$LVS_COVER_JSON"; return 0; fi
  [ -n "$repo" ] && [ -n "$sha" ] || die "--candidates needs SHA and REPO, or LVS_COVER_JSON"
  local list out='[]' id names
  list=$(gh api "repos/$repo/actions/runs" -X GET -f head_sha="$sha" -f per_page=100 \
           | jq -c --arg sha "$sha" --arg wf "$WORKFLOW_NAME" '[.workflow_runs[]
               | select(.name == $wf and .head_sha == $sha
                        and .status == "completed" and .conclusion == "success"
                        and (.event == "pull_request" or .event == "workflow_dispatch"))]')
  while read -r id; do
    [ -n "$id" ] || continue
    [ "$id" != "${RUN:-}" ] || continue
    names=$(gh api "repos/$repo/actions/runs/$id/jobs?per_page=100" --paginate \
              --jq '.jobs[] | select(.conclusion == "success") | .name')
    out=$(jq -nc --argjson a "$out" \
              --argjson m "$(jq -c --argjson id "$id" 'map(select(.id == $id))[0]' <<<"$list")" \
              --argjson j "$(jq -ncR '[inputs]' <<<"$names")" '. + [$m + {jobs: $j}]' <<<"$out")
  done < <(jq -r '.[].id' <<<"$list")
  echo "$out"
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
  local BASE_DATE; BASE_DATE=$(base_date)
  local cands; cands=$(candidates)
  local c id st jobs seen=0
  local best_id='' best_url='' best_st='' best_jobs='' near_id='' near_missing=''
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
    if ! covers "$need" "$jobs"; then
      # the nearest near miss, for the summary: what a run of this sha would still have to add
      [ -n "$near_id$best_id" ] || { near_id=$id; near_missing=$(printf '%s' "$(missing_from "$need" "$jobs")" | paste -sd, -); }
      continue
    fi
    if [ -z "$best_id" ] || { [ -n "$(epoch "$st")" ] && [ "$(epoch "$st")" -gt "$(epoch "$best_st")" ]; }; then
      best_id=$id; best_st=$st; best_jobs=$jobs; best_url=$(jq -r '.html_url // ""' <<<"$c"); near_missing=''
    fi
  done < <(jq -c '.[]?' <<<"$cands")

  local covered=false by='' tier='' url=''
  if [ -n "$best_id" ]; then
    covered=true; by=$best_id; url=$best_url
    tier=$(tier_of <<<"$best_jobs")
  fi
  emit "$scope" "$covered" "$by" "$tier" "$url"
  summary "$covered" "$by" "$tier" "$url" "$scope" "$need" "$seen" "$near_id" "$near_missing"
}

# the scope output lines: the map's keys (what this run WANTED, kept for the record) plus the covered
# keys. On a cover the keys the jobs gate on come back EMPTY and are printed ONCE (a duplicate key in
# $GITHUB_OUTPUT is whatever GitHub last read, and a run that half skipped is worse than one that did):
# `units` and `full` stay what the map decided, so the run still records the tier it was.
emit() { # <scope> <covered> <by> <tier> <url>
  local scope=$1 covered=$2 by=$3 tier=$4 url=$5
  if [ "$covered" = true ]; then
    grep -vE '^(covered|covered_by|covered_tier|covered_url|code|heavy|cells|pg|multi|pgsrc|e2e|soak|soak30|cluster)=' <<<"$scope"
    echo "covered=true"; echo "covered_by=$by"; echo "covered_tier=$tier"; echo "covered_url=$url"
    echo "code=false"; echo "heavy=false"; echo "cells=[]"; echo "pg=off"
    echo "multi=false"; echo "pgsrc=false"; echo "e2e=false"; echo "soak=false"; echo "soak30=false"
    echo "cluster=false"
  else
    grep -vE '^(covered|covered_by|covered_tier|covered_url)=' <<<"$scope"
    echo "covered=false"; echo "covered_by="; echo "covered_tier="; echo "covered_url="
  fi
}

summary() { # <covered> <by> <tier> <url> <scope> <need> <seen> <near-id> <near-missing>
  [ -n "${GITHUB_STEP_SUMMARY:-}" ] || return 0
  local covered=$1 by=$2 tier=$3 url=$4 scope=$5 need=$6 seen=$7 near=$8 near_missing=$9
  local n repo=${REPO:-${GITHUB_REPOSITORY:-}}
  n=$(printf '%s\n' "$need" | grep -cv '^$' || true)
  {
    echo "### one proof per commit"
    echo
    if [ "$covered" = true ]; then
      echo "Covered by run [$by]($url) ($tier tier, the same head sha \`${SHA:0:8}\`): its $n checks passed there, so this run started none of them."
      echo
      echo "Read the logs and the artifacts of that run, not this one: \`ci ok\` is green on this head sha with run \`$by\` as its evidence."
    else
      echo "No covering run on \`${SHA:0:8}\`: this run proves its own $n checks (tier: full=$(key full <<<"$scope"), $(key heavy <<<"$scope")=heavy means the heavy set runs)."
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
  local SHA=1111111111111111111111111111111111111111 OTHER=2222222222222222222222222222222222222222 RUN=1
  local FILES=$'src/engine.rs\ntests/regressions.rs'
  local EV=pull_request

  # the job lists of each tier, from the map itself
  printf '%s\n' "$("$CELLS" --jobs full)"        > "$dir/full"
  printf '%s\n' "$("$CELLS" --jobs base)"        > "$dir/base"
  printf '%s\n' "$("$CELLS" --soak30-names)"     > "$dir/soak30"
  local units; units=$(EVENT=pull_request DRAFT=false LABELS='[]' "$CELLS" --scope <<<"$FILES" | key units)
  printf '%s\n' "$(proof_set "$units" true true false false)" > "$dir/ready"
  cat "$dir/full" "$dir/soak30" > "$dir/full30"
  # a ready pull request's run that skipped the cells (the #358 class of a candidate short of a check)
  grep -v '^integration (' "$dir/ready" > "$dir/ready-nocells"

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

  local sc cov
  # 1. COVERED BY TIER: a completed successful full run (a manual run) covers a ready pull request,
  #    and the summary names it `full`.
  sc=$(scope_of false '[]' "$FILES")
  fixture "$(cand 10 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full30")"
  [ "$(covered_of "$sc" "$dir/c.json")" = true ] || err "a completed successful full run on the same head sha did not cover a ready pull request"
  [ "$(out_of "$sc" "$dir/c.json" | sed -n 's/^covered_tier=//p')" = full ] || err "the covering full run was not named tier full"
  out_of "$sc" "$dir/c.json" | grep -qx 'code=false' || err "a covered run still told the jobs to run (code is not false)"
  out_of "$sc" "$dir/c.json" | grep -qxF 'cells=[]' || err "a covered run still gave the integration matrix cells"
  out_of "$sc" "$dir/c.json" | grep -qx 'covered_by=10' || err "the covered run did not name the covering run id"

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
  fixture "$(cand 19 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full30")"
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

  # 10. a MANUAL run is covered only by a run that also ran the 30-minute soak (a manual run's alone:
  #     scripts/ci-cells.sh rule 6), so a pull request's run cannot stand in for it.
  printf '%s\n' "$(EVENT=workflow_dispatch LONG_SOAK=false proof_set full true true true false)" > "$dir/dispatch"
  grep -q '^soak smoke (' "$dir/dispatch" || err "--needed for a manual run lost the 30-minute soak"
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
soak30=true
cluster=false'
  fixture "$(cand 20 "$SHA" pull_request completed success "$NOW" "$dir/full")"
  EV=workflow_dispatch
  [ "$(covered_of "$dscope" "$dir/c.json")" = false ] || err "a pull request's run covered a manual run, which alone proves the 30-minute soak"
  fixture "$(cand 21 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full30")"
  [ "$(covered_of "$dscope" "$dir/c.json")" = true ] || err "an earlier manual run did not cover this manual run"
  EV=pull_request

  # 11. ci:full ON A DRAFT runs the FULL set (lv-super, 2026-12-03), so only a full candidate covers it.
  sc=$(scope_of true '["ci:full"]' "$FILES")
  grep -qx 'heavy=true' <<<"$sc" || err "a draft pull request labelled ci:full did not get the heavy set: the label must give the author the full proof from the PR's own run"
  fixture "$(cand 22 "$SHA" pull_request completed success "$NOW" "$dir/base")"
  [ "$(covered_of "$sc" "$dir/c.json")" = false ] || err "a draft's base-only run covered a ci:full draft run"
  fixture "$(cand 23 "$SHA" workflow_dispatch completed success "$NOW" "$dir/full30")"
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
  #     decides) and `ci ok` (the verdict, which must report either way), `report` (the nightly's own)
  #     and `image`/`release` (a push to main or a tag runs them, and a push never short-circuits).
  local jid jneeds jif seen_job=''
  while IFS=$'\t' read -r jid jneeds jif; do
    seen_job=$seen_job$jid,
    case " scope ci-ok report image release " in *" $jid "*) continue;; esac
    [ "$jif" != - ] || { err "ci.yml's job '$jid' has no if: -- a covered run cannot skip it"; continue; }
    case $jif in *covered*) ;; *needs.scope.outputs.*) ;; *)
      err "ci.yml's job '$jid' can start on a covered run: its if reads neither a scope output nor covered (gate it on the scope, or add && needs.scope.outputs.covered != 'true')" ;;
    esac
    case $jif in *covered*)
      case " $jneeds " in *scope*) ;; *) err "ci.yml's job '$jid' reads covered but does not need scope: the output would be empty and the job would run" ;; esac;;
    esac
  done < <(awk '
    # "-" for a missing needs:/if: two TABs in a row would be one field to `read`.
    /^jobs:/ { injobs = 1; next }
    injobs && /^  [A-Za-z0-9_-]+:[[:space:]]*$/ {
      if (id != "") print id "\t" (needs == "" ? "-" : needs) "\t" (ifline == "" ? "-" : ifline)
      id = $1; sub(/:$/, "", id); needs = ""; ifline = ""; next }
    id && /^    needs:/ && needs == "" { sub(/^    needs:[[:space:]]*/, ""); needs = $0; next }
    id && /^    if:/ && ifline == "" { sub(/^    if:[[:space:]]*/, ""); ifline = $0; next }
    END { if (id != "") print id "\t" (needs == "" ? "-" : needs) "\t" (ifline == "" ? "-" : ifline) }' .github/workflows/ci.yml)
  [ -n "$seen_job" ] || err "the self-test read no job of ci.yml (the awk found none: a covered run goes unproven)"
  for jid in lint unit integration ci-ok scope soak-pr soak-smoke failover-async gr84-mp scan-image; do
    case ",$seen_job," in *",$jid,"*) ;; *) err "ci.yml's job '$jid' was not read by the self-test (renamed? a covered run would go unproven)";; esac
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

  [ $rc = 0 ] && echo "ci-cover self-test: ok (16 cases: covered by tier / not by tier / failed run / in-progress / another sha / one check short / itself / stale and moved base / main push and nightly / a manual run's soak / ci:full on a draft / docs-only / a push as candidate / every ci.yml job gated / a ci:selected draft covers the ready run and a red-or-missing or foreign-sha proof does not / a base run never covers a ci:selected run)"
  return $rc
}

case ${1:-} in
  --decide) shift; decide;;
  --needed) shift; current_need;;
  --candidates) shift; candidates;;
  --self-test) shift; self_test;;
  *) sed -n '2,31p' "$0" >&2; exit 2;;
esac
