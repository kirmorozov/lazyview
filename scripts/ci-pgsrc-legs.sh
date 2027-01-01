#!/usr/bin/env bash
# The generic leg step of the PostgreSQL-as-source job: .github/workflows/ci.yml's integration-pgsrc
# job has ONE test step and it calls this script; the legs themselves are the files of
# scripts/pgsrc-legs.d/, one per row of the matrix, and EACH of those files carries the
# `# ci-run-block: integration-pgsrc <name>` marker this script's format asks for -- this script is
# the runner, not a step body, so it carries none (step_scripts() of scripts/ci-cells.sh would read
# the PGSRC_CMD examples of this header as commands).
#
#   scripts/ci-pgsrc-legs.sh                run every leg, in file-name order (the CI step's call)
#   scripts/ci-pgsrc-legs.sh --list         the legs the directory holds (id, binary, majors)
#   scripts/ci-pgsrc-legs.sh --print        the commands every leg would run (no servers needed)
#   scripts/ci-pgsrc-legs.sh --check        every leg file's fields AND the pinned leg set, without
#                                           running anything (the run below asks the same question
#                                           first, so a lost leg file is red before a leg runs)
#   scripts/ci-pgsrc-legs.sh --legs         the map rows scripts/ci-cells.sh derives from the files
#   scripts/ci-pgsrc-legs.sh --self-test    this script over a fixture tree: a green leg passes, a
#                                           renamed test, a printed SKIP, a bad field, a missing
#                                           server and a leg file that vanished from the pinned set
#                                           each turn it red
#
# WHY A FILE PER LEG (lv-super's CI-hygiene task of 2026-12-12). Every PostgreSQL-source PR used to
# append to the same three shared lists -- this job's run: steps and their prose in
# .github/workflows/ci.yml, and the MAP and LEGS tables of scripts/ci-cells.sh -- so every landing
# conflicted with every other open PG PR, with about fifteen rows still to come. A row is now a
# file: adding a leg writes scripts/pgsrc-legs.d/<row>.sh and touches nothing another PR also edits.
#
# THE FORMAT. A leg file is bash: this script sources it, and the two CI readers parse it the way
# they already parse scripts/ci-shard-d.sh's step body through the same `# ci-run-block:` marker
# (#707), so no new reading mechanism exists: scripts/ci-cells.sh's invocations() reads the
# PGSRC_CMD line as that job's invocation, its legs() reads the PGSRC_LEGS rows (or derives one per
# test name), and scripts/named-flakes-check.sh reads the names and the strict value from the same
# lines. The fields:
#
#   # ci-run-block: integration-pgsrc "<the leg's name>"   REQUIRED in the first 8 lines: the job
#                                                 the invocation belongs to. scripts/ci-cells.sh
#                                                 attributes PGSRC_CMD to that job through it, and
#                                                 its self-test fails when the leg directory stops
#                                                 being read, so a dropped marker cannot pass
#                                                 quietly.
#   PGSRC_LEG=<id>                                REQUIRED. The row's name: the log stem and the
#                                                 label in this script's output; unique in the
#                                                 directory and a name of PGSRC_LEGS_PINNED
#                                                 (--check pins both, and --self-test bites both).
#   PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv <suite> -- <args...> "
#                                                 REQUIRED, ONE logical line (backslash continuations
#                                                 are fine -- both readers join them). The exact
#                                                 command this leg runs: the two tokens after the
#                                                 script are the manifest and the binary, everything
#                                                 after -- is passed to libtest, and every name
#                                                 after --exact is BOTH run and then grepped out of
#                                                 the leg's log as `test <name> ... ok`, so a
#                                                 renamed or skipped test is red, never an empty
#                                                 green. The value ends with a space before the
#                                                 closing quote: the readers tokenise the joined
#                                                 line and must see the last name unglued from the
#                                                 quote. --check enforces the literal prefix,
#                                                 because that literal is what the readers match.
#   PGSRC_MAJORS=( <flavor>... )                  The compose services this leg binds a server to,
#                                                 in the order they run; each runs the command with
#                                                 LAZYVIEW_TEST_PG_DSNS pinned to that flavor and
#                                                 LAZYVIEW_TEST_REQUIRE_PG=1 (a missing server is a
#                                                 failure, never a skip). Their host ports come out
#                                                 of docker-compose.test.yml -- the file that pins
#                                                 the servers -- never from the leg. Empty: the leg
#                                                 needs no server (the offline lib rows).
#   PGSRC_SERVER=<flavor>                          A single run with that flavor's DSN pinned, no
#                                                 per-major repetition: the rows whose tests are
#                                                 offline but whose step kept a DSN + REQUIRE_PG
#                                                 (they prove what the code does with one).
#   PGSRC_STRICT=<prefix>                          LAZYVIEW_TEST_STRICT for this leg: a SKIP of a
#                                                 test the prefix covers is a failure. Unset: not
#                                                 exported. scripts/named-flakes-check.sh reads this
#                                                 assignment as a strict value of the leg's scope,
#                                                 exactly as it read the inline LAZYVIEW_TEST_STRICT
#                                                 of the step bodies this file replaced.
#   PGSRC_SKIP_REFUSE=1                            Also refuse the printed real-name/tag SKIP line, by
#                                                 name, as the catalog and fn-vocab rows did (their
#                                                 --nocapture logs carry the test's own skip prose).
#   PGSRC_UNITS="<units>"                          The map units of the rows derived from the test
#                                                 names when PGSRC_LEGS is unset; default `pgsrc`.
#   PGSRC_LEGS=( "<binary> <filter> <units>"... )  The map rows scripts/ci-cells.sh's legs() shows
#                                                 for this leg, when a filter is not a test name
#                                                 (a module prefix like `pgsrc::catalog::live::`).
#                                                 Unset: one row per --exact name,
#                                                 `<binary> <name> <PGSRC_UNITS>`. --check fails a
#                                                 row no test of this leg proves, so the map cannot
#                                                 claim a leg the step stopped running.
#   PGSRC_PATHS=( <path>... ) PGSRC_PATH_UNITS="<units>"
#                                                 The scripts/ci-cells.sh MAP rule this row owns --
#                                                 the test files whose change selects those units
#                                                 (the map splices these before its `tests/*` line,
#                                                 which is why paths must be exact). Unset: the
#                                                 suite needs no rule of its own.
#   pgsrc_leg_env() { ... }                        Optional hook, called with <flavor|-> <log>
#                                                 right before each run, for the env a leg needs
#                                                 beyond the server DSN (the TLS row's DSN and CA).
#
# What the script always does per run, as the inline steps did: export LAZYVIEW_HEALTH_ADDR=off,
# tee a log under $LV_TEST_LOGS that the job's skip guard judges, and end the step red on the
# runner's exit status (never tee's) or on a missing by-name ok line.
#
# Shell: Actions runs the step as `bash -e`, so errexit is on here too, and pipefail is on so a
# runner stall cannot hide behind tee. The by-name grep stays the gate that says a test ran: a
# suite that exits 0 having run nothing is the shape #285 was about.
#
# Locally, from a checkout whose ci-bins/ holds the binaries and whose servers are up:
#   LV_TEST_LOGS=tmp/out/ci-test-logs scripts/ci-pgsrc-legs.sh
# and without servers or binaries: --print, --check, --legs and --self-test.
set -eo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 2

PGSRC_DIR=scripts/pgsrc-legs.d/        # the trailing slash is what the readers of scripts/named-flakes-check.sh and scripts/ci-cells.sh read as a directory, never as a missing script
CI_MANIFEST=ci-bins/ci-manifest.tsv
CI_RUNNER=scripts/ci-run-binaries.sh
COMPOSE=docker-compose.test.yml
CMD_PREFIX='scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv '

# THE PINNED LEG SET, as data: one name per PGSRC_LEG= of $PGSRC_DIR, ONE NAME PER LINE, sorted.
#
# WHY A LIST EXISTS. Every reader of that directory reads what is THERE: this script's run mode runs
# the files it finds, scripts/ci-cells.sh's legs() shows the map rows of the files it finds, and
# scripts/named-flakes-check.sh gates by name the names of the files it finds. So a leg file that is
# deleted, renamed to something the *.sh glob does not match, or emptied of its PGSRC_LEG makes all
# three agree the leg never existed: integration-pgsrc runs one fewer leg, the cell map loses the row,
# the by-name gate is gone, and lint stays GREEN. That is the same class as the two false greens of
# 2026-12-12 (`0 passed; 37 filtered out`, and --exact on a bare lib-test name exiting 0), and it is
# the rule the step bodies this job moved out of .github/workflows/ci.yml used to state in their own
# comments: a leg that stops running turns that step red instead of vanishing quietly. The empty
# directory was already refused below; this is that rule one level finer, per leg.
#
# ADDING A LEG MEANS ADDING ITS NAME HERE *AND* ITS FILE IN $PGSRC_DIR -- and here ONLY.
# scripts/ci-cells.sh --self-test used to hold a second copy of these names; it now reads this list
# (pgsrc_pinned_names() there), because a leg cannot disappear silently from a list that exists once:
# a name pinned with no file is red (the loop below), a file with no pinned name is red (the other
# loop), and both are the same two checks the copy used to drive. The copy bought nothing a reviewer
# would otherwise miss -- retiring a leg means deleting its file and its name in one PR either way, and
# a merge that lost a name while its file stayed is caught by the second loop -- and it cost every
# PostgreSQL PR a two-file edit and a merge round, which is what this file exists to avoid. What the
# list's authority rests on is being reviewed data in the diff, and that is why the shape matters:
# one name per line, sorted, so two PRs that each add a leg add two lines instead of reflowing one
# wrapped paragraph, and a changed leg set reviews as added and removed NAMES. Sortedness and
# duplicates are checked in code below, not promised in prose, and scripts/ci-cells.sh --self-test
# reddens lint when the list drifts from the directory or the runner stops reading it -- no leg can be
# dropped by editing one of them.
#
# PGSRC_LEGS_EXPECTED overrides the set for THIS SCRIPT's --self-test fixture tree only (the fixtures
# are four legs of their own; CI never sets it). Setting it EMPTY asks for no leg at all -- it does not
# switch the pin off, it makes every real leg an unexpected one.
PGSRC_LEGS_PINNED=(
  boundaries
  build-read
  build-truncate-vs-swap
  cursor
  ddl-check
  engine-build
  engine-reads
  engine-repair
  engine-stream
  export-snapshot
  failover-engine-branch-stop
  failover-engine-follow
  failover-engine-restart
  failover-promote
  failover-resume-gate
  failover-standby-admit
  fence
  flags
  generic
  harness-selftest
  items
  meta-engine
  meta-on-source-failover
  meta-twin
  metrics
  pg-source-tests
  pgsrc-catalog
  pgsrc-fn-vocab
  pgsrc-group-scope
  pgsrc-jsonb-units
  pgsrc-walsender-tests
  preflight
  publication-truncate
  quiet-source
  ready
  resume-identity
  resume-verdict-code
  row-decode
  row-image-layout
  slot
  slot-lost
  slot-reopen
  smoke
  stream-admission
  throttled-bytes
  transport
  transport-tls-pg17-tls
  truncation
)

die() { echo "::error::$*" >&2; exit 1; }

leg_files() { # every leg file, in the order they run (a file in the directory IS a leg)
  local f
  for f in "$PGSRC_DIR"*.sh; do
    [ -f "$f" ] && printf '%s\n' "$f"
  done
  return 0
}

# the leg names the directory declares, one per line, in run order -- sourced the way the run reads a
# file, so the pinned-set comparison below sees exactly the ids --check validates and not a grep's guess
# at one. A file that does not source, or sources without naming its leg, dies with the message the run
# itself would have given: the comparison never reports a missing leg for a file that is really broken.
leg_ids() {
  local f id
  while IFS= read -r f; do
    id=$( ( unset PGSRC_LEG PGSRC_CMD PGSRC_MAJORS PGSRC_SERVER PGSRC_STRICT PGSRC_UNITS PGSRC_LEGS \
                PGSRC_SKIP_REFUSE PGSRC_PATHS PGSRC_PATH_UNITS pgsrc_leg_env \
                PGSRC_LEG_FILE CMD_WORDS CMD_BIN CMD_ARGS CMD_TESTS
              PGSRC_LEG_FILE=$f
              # shellcheck disable=SC1090
              source "$f"
              printf '%s' "${PGSRC_LEG:-}" ) ) \
      || die "$f: the leg file is not valid (the ::error:: above says what it is missing)"
    [ -n "$id" ] || die "$f: no PGSRC_LEG (the row's name, and its log stem)"
    printf '%s\n' "$id"
  done <<<"$LEGS_FILES"
  return 0
}

# the directory against PGSRC_LEGS_PINNED: <ids it declares, one per line or space separated>. Called by
# --check (the gate lint reads) and by the run mode (the CI step itself), so a leg cannot go missing in
# either the gate or the job. WHY BOTH: --check without the run is a gate nobody's tests hide from but
# the job still runs the shortened set, and the run without the gate says nothing to the author until
# 40 minutes of servers are up. See PGSRC_LEGS_PINNED for why the set is data at all.
leg_check_pinned() {
  local want have id w
  local -a ids=() want_list=()
  # shellcheck disable=SC2206 # the ids are single words, and splitting them is the point
  ids=(${1:-})
  # the tree's own set is the array above; the fixture override (PGSRC_LEGS_EXPECTED, set EMPTY by one
  # self-test case to ask what a leg with no pin looks like) is a plain string of names
  # shellcheck disable=SC2206
  if [ -n "${PGSRC_LEGS_EXPECTED+set}" ]; then want_list=(${PGSRC_LEGS_EXPECTED})
  else want_list=(${PGSRC_LEGS_PINNED[@]+"${PGSRC_LEGS_PINNED[@]}"}); fi
  # the shape of the list is part of the check, not a style note: a sorted, one-name-per-line list is
  # what makes two PRs that each add a leg merge as two added lines instead of reflowing a wrapped
  # paragraph, and a name that appears twice (the shape of a merge that kept both sides) makes the pin
  # accept a directory that lost the other leg. Checked only on the real list: the self-test's fixture
  # override is four names in the order its fixtures are written.
  if [ -z "${PGSRC_LEGS_EXPECTED+set}" ] && [ "${#want_list[@]}" -gt 0 ]; then
    local names sorted dupes
    names=$(printf '%s\n' "${want_list[@]}")
    sorted=$(printf '%s\n' "${want_list[@]}" | LC_ALL=C sort)
    [ "$names" = "$sorted" ] \
      || die "PGSRC_LEGS_PINNED is not sorted: '$(comm -13 <(printf '%s\n' "$names") <(printf '%s\n' "$sorted") | tr '\n' ' ')is out of order. Keep the list one name per line and in LC_ALL=C order: that is what makes a leg set that changed review as added and removed NAMES, and what makes two PRs that each add a leg merge without a conflict."
    dupes=$(printf '%s\n' "${want_list[@]}" | LC_ALL=C sort | uniq -d)
    [ -z "$dupes" ] \
      || die "PGSRC_LEGS_PINNED names '$(tr '\n' ' ' <<<"$dupes")' twice: the list is the contract, and a name in it twice (the usual shape is a merge that kept both sides) lets the directory lose the other leg and stay green."
  fi
  # both sides flattened to single spaces: a name is one per line here and in the fixture override,
  # and a name at the end of a line is followed by a newline, which the `*" $name "*` tests below read
  # as "not in the list" -- the bug that would have red every real leg on its first commit.
  want=" ${want_list[*]:-} "
  want=" ${want//[[:space:]]/ } "
  have=" ${ids[*]+"${ids[*]}"} "
  have=" ${have//[[:space:]]/ } "
  for w in $want; do
    case $have in *" $w "*) ;; *)
      die "no leg file of $PGSRC_DIR declares PGSRC_LEG=$w: PGSRC_LEGS_PINNED says integration-pgsrc runs that leg and the directory does not hold it, so the leg has vanished -- the job would run one fewer leg, scripts/ci-cells.sh would lose its map row and scripts/named-flakes-check.sh its by-name gate, all three reading this same directory and none of them calling the loss an error. Put the file back; take the name out of PGSRC_LEGS_PINNED only when the leg was really retired (scripts/ci-cells.sh --self-test reads this same list, so there is nothing else to edit)." ;;
    esac
  done
  for id in ${ids[@]+"${ids[@]}"}; do
    case " $want " in *" $id "*) ;; *)
      die "$PGSRC_DIR holds a leg named '$id' that PGSRC_LEGS_PINNED does not name: a leg the pinned set does not know is a leg no reviewer of the list was asked about, and its map row and by-name gate are not covered by anything. Add the name to PGSRC_LEGS_PINNED in the same commit as the file." ;;
    esac
  done
}

# the host port docker-compose.test.yml publishes for a PostgreSQL flavor on 127.0.0.1
pgsrc_port() { # <flavor>
  awk -v want="$1" '
    /^  [A-Za-z0-9_.-]+:[[:space:]]*$/ { s = $1; sub(/:$/, "", s); next }
    s == want && !found && match($0, /127\.0\.0\.1:[0-9]+:5432/) {
      p = substr($0, RSTART, RLENGTH); sub(/^127\.0\.0\.1:/, "", p); sub(/:5432$/, "", p)
      print p; found = 1 }
    END { if (!found) exit 3 }
  ' "$COMPOSE"
}

pgsrc_dsn() { printf 'postgres://lv:lv@127.0.0.1:%s/lvtest' "$1"; }

# split PGSRC_CMD into the caller's CMD_WORDS / CMD_BIN / CMD_ARGS / CMD_TESTS arrays and refuse
# anything the readers would misparse. Called by every mode, so no reader can see a command shape
# that --check would not have caught.
leg_parse_cmd() {
  local -a w=()
  read -r -a w <<<"${PGSRC_CMD:-}"
  CMD_WORDS=(${w[@]+"${w[@]}"})
  [ "${#CMD_WORDS[@]}" -ge 5 ] || die "$PGSRC_LEG_FILE: PGSRC_CMD must be '$CMD_PREFIX<suite> -- <args> ' (the literal prefix is what scripts/ci-cells.sh and scripts/named-flakes-check.sh match)"
  [ "${CMD_WORDS[0]} ${CMD_WORDS[1]} " = "$CMD_PREFIX" ] \
    || die "$PGSRC_LEG_FILE: PGSRC_CMD must start with the literal '$CMD_PREFIX' (readers parse it by this exact prefix, and the script runs it verbatim)"
  local i dd=0 ex=-1
  for i in "${!CMD_WORDS[@]}"; do
    [ "${CMD_WORDS[i]}" = "--" ] && { dd=$i; break; }
  done
  [ "$dd" -ge 3 ] || die "$PGSRC_LEG_FILE: PGSRC_CMD needs the manifest tokens, a binary and a -- before the libtest arguments"
  CMD_BIN=${CMD_WORDS[dd-1]}
  [ -n "$CMD_BIN" ] || die "$PGSRC_LEG_FILE: PGSRC_CMD names no binary before --"
  for i in $(seq $((dd + 1)) $(( ${#CMD_WORDS[@]} - 1 )) ); do
    [ "${CMD_WORDS[i]}" = "--exact" ] && ex=$i
  done
  if [ "${PGSRC_WHOLE:-0}" = 1 ]; then
    # a whole-binary leg (main's (6f) shape): the binary runs UNFILTERED and the by-name gate
    # names its tests from the PGSRC_LEGS rows -- the same names the map carries.
    [ "$ex" -lt 0 ] || die "$PGSRC_LEG_FILE: PGSRC_WHOLE=1 and --exact cannot mix: a whole-binary leg filters nothing"
  else
    [ "$ex" -ge 0 ] || die "$PGSRC_LEG_FILE: PGSRC_CMD must pass --exact: the leg names its tests one by one, which is what makes the by-name grep and the map rows mean something. A leg that must run the WHOLE binary the way main's step did sets PGSRC_WHOLE=1 and names its gates on the PGSRC_LEGS rows"
  fi
  CMD_ARGS=(); CMD_TESTS=()
  local seen=0 t
  for t in "${CMD_WORDS[@]:$((dd + 1))}"; do
    if [ "$seen" = 1 ]; then
      case $t in -*) ;; *) CMD_TESTS+=("$t") ;; esac
      continue
    fi
    [ "$t" = "--exact" ] && { seen=1; }
    CMD_ARGS+=("$t")
  done
  if [ "${PGSRC_WHOLE:-0}" = 1 ] && [ "${#CMD_TESTS[@]}" -eq 0 ]; then
    local _l _t _u
    for _l in ${PGSRC_LEGS[@]+"${PGSRC_LEGS[@]}"}; do
      read -r _ _t _u <<<"$_l"
      CMD_TESTS+=("$_t")
    done
  fi
  [ "${#CMD_TESTS[@]}" -gt 0 ] || die "$PGSRC_LEG_FILE: --exact names no test: a leg that names no test runs nothing and stays green (a PGSRC_WHOLE=1 leg names its gates on the PGSRC_LEGS rows)"
  for t in "${CMD_TESTS[@]}"; do
    case $t in
      '' | *[[:space:]]* | *'"'*) die "$PGSRC_LEG_FILE: test name '$t' is empty or carries a quote -- PGSRC_CMD must end the value with a space before the closing quote so the last name tokenises clean" ;;
    esac
  done
}

# validate the whole file's fields after sourcing (the caller sources in its own subshell)
leg_check_fields() {
  [ -n "${PGSRC_LEG:-}" ] || die "$PGSRC_LEG_FILE: no PGSRC_LEG (the row's name, and its log stem)"
  leg_parse_cmd
  local m
  for m in ${PGSRC_MAJORS[@]+"${PGSRC_MAJORS[@]}"}; do
    pgsrc_port "$m" >/dev/null \
      || die "$PGSRC_LEG_FILE: PGSRC_MAJORS names '$m', which $COMPOSE publishes no 127.0.0.1:5432 port for"
    if [ -n "${SERVICES:-}" ]; then
      case " $SERVICES " in *" $m "*) ;; *)
        die "$PGSRC_LEG_FILE: PGSRC_MAJORS names '$m' but the job's SERVICES does not boot it ('$SERVICES'): the leg would run against a server that never starts" ;;
      esac
    fi
  done
  if [ -n "${PGSRC_SERVER:-}" ]; then
    pgsrc_port "$PGSRC_SERVER" >/dev/null \
      || die "$PGSRC_LEG_FILE: PGSRC_SERVER names '$PGSRC_SERVER', which $COMPOSE publishes no 127.0.0.1:5432 port for"
    [ -z "${PGSRC_MAJORS[*]:-}" ] \
      || die "$PGSRC_LEG_FILE: PGSRC_SERVER and PGSRC_MAJORS are alternatives: a row either pins one DSN or walks the majors"
  fi
  local row b f t hit
  for row in ${PGSRC_LEGS[@]+"${PGSRC_LEGS[@]}"}; do
    read -r b f _ <<<"$row"
    [ -n "$b" ] && [ -n "$f" ] || die "$PGSRC_LEG_FILE: PGSRC_LEGS row '$row' is not '<binary> <filter> <units...>'"
    hit=0
    for t in "${CMD_TESTS[@]}"; do
      [ "$b" = "$CMD_BIN" ] || continue
      [ "${t#"$f"}" != "$t" ] && { hit=1; break; }
    done
    [ "$hit" = 1 ] || die "$PGSRC_LEG_FILE: PGSRC_LEGS row '$row' matches no test this leg runs: the map would claim a leg the step does not prove (a renamed test, or one moved to another leg's file)"
  done
  local p
  for p in ${PGSRC_PATHS[@]+"${PGSRC_PATHS[@]}"}; do
    case $p in
      *[*?*\$\{*]*) die "$PGSRC_LEG_FILE: PGSRC_PATHS names a pattern ('$p'): a row owns exact paths, because scripts/ci-cells.sh splices the rule where the catch-all would otherwise match" ;;
    esac
    [ -e "$p" ] || die "$PGSRC_LEG_FILE: PGSRC_PATHS names $p, which the tree does not have"
  done
}

# the map rows this file gives scripts/ci-cells.sh's legs(): the declared ones, else one per name
leg_map_rows() {
  local row t
  if [ -n "${PGSRC_LEGS[*]:-}" ]; then
    for row in "${PGSRC_LEGS[@]}"; do printf '%s\n' "$row"; done
  else
    for t in "${CMD_TESTS[@]}"; do printf '%s %s %s\n' "$CMD_BIN" "$t" "${PGSRC_UNITS:-pgsrc}"; done
  fi
}

# the MAP rules this file gives scripts/ci-cells.sh's rules()
leg_map_rules() {
  local p
  [ -n "${PGSRC_PATHS[*]:-}" ] || return 0
  for p in "${PGSRC_PATHS[@]}"; do printf '%s %s\n' "$p" "${PGSRC_PATH_UNITS:-base lts pgsrc}"; done
}

# A skip line used to be `SKIP <tag>: ...`; it is now `SKIP <real> [tag]: ...` when the
# scenario tag differs. Accept the real path, its last segment, the bracketed tag, and the old
# tag-only shape so this gate keeps refusing a skip after either harness spelling appears.
skip_named() {
  local name=$1 log=$2
  grep -qF "SKIP $name:" "$log" ||
    grep -qF "SKIP $name [" "$log" ||
    grep -qF "::$name:" "$log" ||
    grep -qF "::$name [" "$log" ||
    grep -qF " [$name]:" "$log"
}

# one run of one leg: the environment, the command, then the by-name gate on its log.
# leg_run_one <flavor-or-empty> <log>
leg_run_one() {
  local major=$1 log=$2 rc t
  echo "::group::$PGSRC_LEG${major:+ on $major}"
  if [ "$MODE" = print ]; then
    local -a envv=(LAZYVIEW_HEALTH_ADDR=off)
    if [ -n "${major:-}" ]; then
      envv=("LAZYVIEW_TEST_PG_DSNS=$major=$(pgsrc_dsn "$(pgsrc_port "$major")")" "LAZYVIEW_HEALTH_ADDR=off" "LAZYVIEW_TEST_REQUIRE_PG=1")
    fi
    [ -z "${PGSRC_SERVER:-}" ] || envv=("LAZYVIEW_TEST_PG_DSNS=$PGSRC_SERVER=$(pgsrc_dsn "$(pgsrc_port "$PGSRC_SERVER")")" "LAZYVIEW_HEALTH_ADDR=off" "LAZYVIEW_TEST_REQUIRE_PG=1")
    if [ -n "${PGSRC_STRICT:-}" ]; then envv+=("LAZYVIEW_TEST_STRICT=$PGSRC_STRICT"); fi
    printf '%s\t%s\t%s\t%s\n' "$PGSRC_LEG" "${major:--}" \
      "$(printf '%s ' "${envv[@]}")" "${CMD_WORDS[*]}"
  else
    mkdir -p "$LV_TEST_LOGS"
    export LAZYVIEW_HEALTH_ADDR=off
    if [ -n "${major:-}" ]; then
      export LAZYVIEW_TEST_PG_DSNS="$major=$(pgsrc_dsn "$(pgsrc_port "$major")")"
      export LAZYVIEW_TEST_REQUIRE_PG=1
    fi
    if [ -n "${PGSRC_SERVER:-}" ]; then
      export LAZYVIEW_TEST_PG_DSNS="$PGSRC_SERVER=$(pgsrc_dsn "$(pgsrc_port "$PGSRC_SERVER")")"
      export LAZYVIEW_TEST_REQUIRE_PG=1
    fi
    if [ -n "${PGSRC_STRICT:-}" ]; then export LAZYVIEW_TEST_STRICT="$PGSRC_STRICT"; fi
    declare -F pgsrc_leg_env >/dev/null && pgsrc_leg_env "${major:-}" "$log"
    # errexit is on here (the CI step runs the step body with `bash -e`), so the pipeline is run
    # with it off for one command: the status belongs to the suite, and it is judged two lines
    # below, where the message names the leg, the binary, the exit code and the log. PIPESTATUS
    # is not read through `|| true` -- that would replace it with true's status.
    set +e
    "${CMD_WORDS[@]}" 2>&1 | tee "$log"
    rc=${PIPESTATUS[0]}
    set -e
    [ "$rc" = 0 ] || { echo "::error::$PGSRC_LEG${major:+ on $major}: $CMD_BIN exited $rc (see $log)"; exit 1; }
    for t in "${CMD_TESTS[@]}"; do
      if [ "${PGSRC_SKIP_REFUSE:-0}" = 1 ] && skip_named "$t" "$log"; then
        echo "::error::$PGSRC_LEG${major:+ on $major}: $t reported SKIP (the require gate must fail a missing server, not skip; see $log)"
        exit 1
      fi
      grep -q "^test $t \.\.\. ok$" "$log" \
        || { echo "::error::$PGSRC_LEG${major:+ on $major}: $t did not run and pass (see $log)"; exit 1; }
    done
    echo "ok: $PGSRC_LEG${major:+ on $major} -- ${#CMD_TESTS[@]} named test(s) of $CMD_BIN ran and passed ($log)"
  fi
  echo "::endgroup::"
}

# one leg file: source it in isolation, validate, then every flavor it names (once when none)
leg_run() { # <file>
  local file=$1 major
  PGSRC_LEG_FILE=$file
  # shellcheck disable=SC1090
  source "$file"
  leg_check_fields
  if [ "$MODE" = legs ]; then
    leg_map_rows
    leg_map_rules | sed 's/^/@MAP@ /'
    return 0
  fi
  if [ -n "${PGSRC_MAJORS[*]:-}" ]; then
    for major in "${PGSRC_MAJORS[@]}"; do
      leg_run_one "$major" "${LV_TEST_LOGS:-tmp/out/ci-test-logs}/$PGSRC_LEG-$major.log"
    done
  else
    leg_run_one "" "${LV_TEST_LOGS:-tmp/out/ci-test-logs}/$PGSRC_LEG.log"
  fi
}

# run one mode over every leg file, each in its own subshell so one file cannot leak fields
each_leg() {
  local f
  while IFS= read -r f; do
    ( unset PGSRC_LEG PGSRC_CMD PGSRC_MAJORS PGSRC_SERVER PGSRC_STRICT PGSRC_UNITS PGSRC_LEGS \
            PGSRC_SKIP_REFUSE PGSRC_PATHS PGSRC_PATH_UNITS pgsrc_leg_env \
            PGSRC_LEG_FILE CMD_WORDS CMD_BIN CMD_ARGS CMD_TESTS
      PGSRC_LEG_FILE=$f
      leg_run "$f" )
  done <<<"$LEGS_FILES"
}

# ---- the self-test ---------------------------------------------------------------------------
# This script over a fixture tree. The runner is the only thing in CI that decides whether a
# PostgreSQL-source test ran, and a runner that is wrong in the WRONG direction is invisible: a
# by-name gate that greps nothing is green, an environment that is not exported is a suite that
# skips, and a leg file that never parses runs no test and stays green. So the fixture drives the
# real script (a copy of this file, with a stub scripts/ci-run-binaries.sh in place of cargo) and
# asks, for each shape, the colour it must be. Nothing here touches a server: the DSN the legs get
# is checked against the fixture's compose file, which is the point of the ports.
self_test() {
  local fix rc n_pass=0 n_fail=0 out
  fix=$(mktemp -d "${TMPDIR:-/tmp}/ci-pgsrc-legs-selftest.XXXXXX")
  # shellcheck disable=SC2064
  trap "rm -rf '$fix'" EXIT
  mkdir -p "$fix/scripts/pgsrc-legs.d" "$fix/ci-bins" "$fix/logs"
  cp "${BASH_SOURCE[0]}" "$fix/scripts/ci-pgsrc-legs.sh"
  printf 'x\n' >"$fix/ci-bins/ci-manifest.tsv"
  # the fixture's servers: the shape docker-compose.test.yml has, with its own ports
  cat >"$fix/docker-compose.test.yml" <<'YML'
services:
  pg17:
    image: postgres:17
    ports:
      - "127.0.0.1:35433:5432"
  pg18:
    image: postgres:18
    ports:
      - "127.0.0.1:35434:5432"
YML
  # the stub binary runner: records the argv and the LAZYVIEW_* environment of every invocation and
  # answers libtest-shaped output for the names it was given. STUB_DROP hides one ok line (a renamed
  # test), STUB_SKIP_PRINT adds the printed SKIP line a --nocapture log carries, STUB_FAIL exits 1.
  cat >"$fix/scripts/ci-run-binaries.sh" <<'STUB'
#!/usr/bin/env bash
manifest=$1; bin=$2; shift 2
{ printf 'inv\t%s\targs=%s\t%s\n' "$bin" "$*" \
    "$(for k in LAZYVIEW_TEST_PG_DSNS LAZYVIEW_TEST_REQUIRE_PG LAZYVIEW_TEST_STRICT LAZYVIEW_HEALTH_ADDR; do
         v=${!k-}; [ -n "$v" ] && printf '%s=%s ' "$k" "$v"; done)"
} >>"${STUB_RECORD:?}"
ex=0; names=()
for a in "$@"; do
  [ "$a" = "--exact" ] && { ex=1; continue; }
  [ "$ex" = 1 ] || continue
  case $a in -*) continue ;; esac
  names+=("$a")
done
if [ "${STUB_FAIL:-0}" = 1 ]; then echo "the suite failed"; exit 1; fi
for n in ${names[@]+"${names[@]}"}; do
  [ "$n" = "${STUB_DROP:-}" ] && continue
  echo "test $n ... ok"
  case "${STUB_SKIP_PRINT:-0}" in
    1) echo "SKIP $n: no server" ;;
    2) echo "SKIP $n [scenario_tag]: no server" ;;
  esac
done
echo "test result: ok. passed; 0 failed; 0 ignored; 0 measured"
STUB
  chmod +x "$fix/scripts/ci-run-binaries.sh"
  leg_fixture() { # <file> <line>...
    local f=$1; shift
    { printf '%s\n' '#!/usr/bin/env bash' '# ci-run-block: integration-pgsrc "fixture leg"' "$@"; } \
      >"$fix/scripts/pgsrc-legs.d/$f"
  }
  build_fixture() {
    rm -f "$fix"/scripts/pgsrc-legs.d/*.sh; rm -rf "$fix/logs"; mkdir -p "$fix/logs"
    leg_fixture 10-green.sh 'PGSRC_LEG=green' 'PGSRC_SERVER=pg17' 'PGSRC_STRICT=pgsrc_' \
      'PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv green -- --color never --exact green_case_one green_case_two "'
    leg_fixture 20-majors.sh 'PGSRC_LEG=majors' 'PGSRC_MAJORS=(pg17 pg18)' \
      'PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv majors -- --color never --exact majors_case "'
    leg_fixture 30-skiprefuse.sh 'PGSRC_LEG=skiprefuse' 'PGSRC_SKIP_REFUSE=1' \
      'PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv skiprefuse -- --color never --exact skip_case "'
    leg_fixture 40-derived.sh 'PGSRC_LEG=derived' 'PGSRC_UNITS="base pgsrc"' \
      'PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv lib -- --color never --exact derived_case "'
  }
  run_fix() { # <ok|fail> <must-contain> [env=V ...] -- [mode args]
    local want=$1 want_s=$2; shift 2
    local -a envs=() args=()
    while [ $# -gt 0 ] && [ "$1" != "--" ]; do envs+=("$1"); shift; done
    [ $# -gt 0 ] && shift
    args=("$@")
    # `|| rc=$?` and not `rc=$?` on the next line: this script runs under errexit, as the CI step
    # does, and a red fixture run would otherwise end the SELF-TEST instead of being reported.
    # PGSRC_LEGS_EXPECTED is the fixture's own four legs (PGSRC_LEGS_PINNED is the tree's own leg list):
    # the fixture tree is not the real leg directory, and a case below overrides it again to ask what
    # happens when a fixture leg goes missing. It is written across a line break ON PURPOSE: the real
    # list is, and a name at the end of a line is the shape the comparison must still see (a version
    # of this that matched on spaces alone reported every real leg as unpinned).
    out=$( cd "$fix" && env STUB_RECORD="$fix/record.tsv" LV_TEST_LOGS=logs SERVICES="pg17 pg18" \
             PGSRC_LEGS_EXPECTED=$'green majors\nskiprefuse derived' \
             ${envs[@]+"${envs[@]}"} bash scripts/ci-pgsrc-legs.sh ${args[@]+"${args[@]}"} 2>&1 ) \
        && rc=0 || rc=$?
    if [ "$want" = ok ] && [ $rc -ne 0 ]; then
      n_fail=$((n_fail + 1)); echo "FAIL (wanted green, got rc $rc): $want_s"; printf '%s\n' "$out" | sed 's/^/      /'
    elif [ "$want" = fail ] && [ $rc -eq 0 ]; then
      n_fail=$((n_fail + 1)); echo "FAIL (wanted red, got green): $want_s"; printf '%s\n' "$out" | sed 's/^/      /'
    elif ! grep -qF -- "$want_s" <<<"$out"; then
      n_fail=$((n_fail + 1)); echo "FAIL ($want, but no '$want_s' in it): $want_s"; printf '%s\n' "$out" | sed 's/^/      /'
    else
      n_pass=$((n_pass + 1)); echo "ok    $want_s"
    fi
  }

  # 1. the green shape: every leg runs, and each run carries the environment its fields promised --
  #    the server legs the flavor's own DSN out of the compose file plus REQUIRE_PG, every run the
  #    health switch off, the strict leg its prefix.
  build_fixture
  : >"$fix/record.tsv"
  run_fix ok "ran its named tests for real"
  while IFS= read -r want; do
    if grep -qF -- "$want" "$fix/record.tsv"; then
      n_pass=$((n_pass + 1)); printf 'ok    a run carried: %s...\n' "${want:0:60}"
    else
      n_fail=$((n_fail + 1)); echo "FAIL  no such recorded run: $want"; sed 's/^/      /' "$fix/record.tsv"
    fi
  done <<'WANT'
inv	green	args=-- --color never --exact green_case_one green_case_two	LAZYVIEW_TEST_PG_DSNS=pg17=postgres://lv:lv@127.0.0.1:35433/lvtest LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_TEST_STRICT=pgsrc_ LAZYVIEW_HEALTH_ADDR=off 
inv	majors	args=-- --color never --exact majors_case	LAZYVIEW_TEST_PG_DSNS=pg17=postgres://lv:lv@127.0.0.1:35433/lvtest LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_HEALTH_ADDR=off 
inv	majors	args=-- --color never --exact majors_case	LAZYVIEW_TEST_PG_DSNS=pg18=postgres://lv:lv@127.0.0.1:35434/lvtest LAZYVIEW_TEST_REQUIRE_PG=1 LAZYVIEW_HEALTH_ADDR=off 
inv	lib	args=-- --color never --exact derived_case	LAZYVIEW_HEALTH_ADDR=off 
WANT
  for f in green.log majors-pg17.log majors-pg18.log skiprefuse.log derived.log; do
    if [ -s "$fix/logs/$f" ]; then
      n_pass=$((n_pass + 1)); echo "ok    the job's skip guard finds a log at logs/$f"
    else
      n_fail=$((n_fail + 1)); echo "FAIL  no log written at logs/$f: the skip guard would judge nothing"
    fi
  done

  # 2. a test that did not run is red, never empty-green (#285's shape): one ok line missing.
  build_fixture
  run_fix fail "did not run and pass" STUB_DROP=majors_case
  # 3. a printed SKIP is red where the leg refuses it (the catalog and fn-vocab rows do), and the
  #    same printed SKIP passes a leg that does not: the flag, not the by-name grep, is the gate.
  build_fixture
  run_fix fail "reported SKIP" STUB_SKIP_PRINT=1
  build_fixture
  run_fix fail "reported SKIP" STUB_SKIP_PRINT=2
  build_fixture
  sed -i '/^PGSRC_SKIP_REFUSE=/d' "$fix/scripts/pgsrc-legs.d/30-skiprefuse.sh"
  run_fix ok "ran its named tests for real" STUB_SKIP_PRINT=1
  # 4. the command exiting 1 is red even when its log looks fine (the runner cannot hide behind tee).
  build_fixture
  run_fix fail "exited 1" STUB_FAIL=1

  # 5. a leg file the readers would misparse never reaches CI: the literal prefix is what
  #     scripts/ci-cells.sh and scripts/named-flakes-check.sh match, so --check pins it.
  build_fixture
  sed -i 's|^PGSRC_CMD="scripts/ci-run-binaries.sh|PGSRC_CMD="env scripts/ci-run-binaries.sh|' \
    "$fix/scripts/pgsrc-legs.d/10-green.sh"
  run_fix fail "must start with the literal" -- --check
  # 6. a leg that names no test runs nothing and stays green: --exact without names is red here.
  build_fixture
  sed -i 's| --exact green_case_one green_case_two | |' "$fix/scripts/pgsrc-legs.d/10-green.sh"
  run_fix fail "must pass --exact" -- --check
  # 7. a server no compose file boots (the leg would run against nothing).
  build_fixture
  sed -i 's/^PGSRC_MAJORS=(pg17 pg18)/PGSRC_MAJORS=(pg99)/' "$fix/scripts/pgsrc-legs.d/20-majors.sh"
  run_fix fail "publishes no 127.0.0.1:5432 port" -- --check
  # 8. two legs with one name would overwrite each other's log, and the skip guard would then judge
  #    one run twice.
  build_fixture
  sed 's/^PGSRC_LEG=derived/PGSRC_LEG=green/' \
    "$fix/scripts/pgsrc-legs.d/40-derived.sh" >"$fix/scripts/pgsrc-legs.d/50-dupe.sh"
  run_fix fail "two leg files use PGSRC_LEG=green" -- --check
  # 9. a map row no test of the leg proves is a map that claims a leg the step stopped running.
  build_fixture
  # (a filter with no :: in it on purpose: scripts/named-flakes-check.sh reads this very file, and a
  # ::-shaped phantom in it would be reported as a filter that matches no test -- the gate reading
  # its own fixture as CI, which is the thing its own self-test fixtures assemble from pieces too)
  sed -i '/^PGSRC_SERVER=/a PGSRC_LEGS=( "lib no_such_prefix_of_any_test_of_this_leg pgsrc" )' \
    "$fix/scripts/pgsrc-legs.d/10-green.sh"
  run_fix fail "matches no test this leg runs" -- --check

  # 10. the two preconditions of the CI step: without LV_TEST_LOGS the guard has no logs, and
  #     without the manifest artifact no binary exists. Both stop the run instead of passing it.
  build_fixture
  run_fix fail "LV_TEST_LOGS is empty" LV_TEST_LOGS=
  : >"$fix/ci-bins/ci-manifest.tsv"
  run_fix fail "ci-manifest.tsv is missing or empty"
  printf 'x\n' >"$fix/ci-bins/ci-manifest.tsv"

  # 11. the map rows scripts/ci-cells.sh derives: one row per named test with the leg's units, and
  #     the declared PGSRC_LEGS rows verbatim for a leg that declares them.
  build_fixture
  out=$( cd "$fix" && env LV_TEST_LOGS=logs SERVICES="pg17 pg18" bash scripts/ci-pgsrc-legs.sh --legs 2>&1 ) || true
  if grep -qx 'lib derived_case base pgsrc' <<<"$out" && grep -qx 'majors majors_case pgsrc' <<<"$out"; then
    n_pass=$((n_pass + 1)); echo "ok    --legs derives one map row per named test"
  else
    n_fail=$((n_fail + 1)); echo "FAIL  --legs did not derive the rows"; printf '%s\n' "$out" | sed 's/^/      /'
  fi

  # 12. the pinned leg set (the case a deleted leg file used to pass quietly): the directory has to
  #     carry EXACTLY the names the script pins, because a leg file that is gone takes its map row in
  #     scripts/ci-cells.sh and its by-name gate in scripts/named-flakes-check.sh with it -- every
  #     reader reads the directory, so all three agree the leg never existed and lint stays green. The
  #     fixture's expected set is the four legs above (PGSRC_LEGS_PINNED is the real tree's own list).
  build_fixture
  run_fix ok "every field valid" -- --check
  build_fixture
  rm "$fix/scripts/pgsrc-legs.d/40-derived.sh"
  run_fix fail "declares PGSRC_LEG=derived" -- --check
  #     and not in the job either: the CI step refuses the shortened directory before a leg runs, so a
  #     gate someone forgot to run cannot be the only thing standing between a lost leg and a green run.
  build_fixture
  rm "$fix/scripts/pgsrc-legs.d/30-skiprefuse.sh"
  run_fix fail "declares PGSRC_LEG=skiprefuse"
  #     a leg the set does not name is the mirror case: it runs, and nothing was ever asked about it.
  build_fixture
  sed 's/^PGSRC_LEG=derived/PGSRC_LEG=unpinned/' \
    "$fix/scripts/pgsrc-legs.d/40-derived.sh" >"$fix/scripts/pgsrc-legs.d/50-extra.sh"
  run_fix fail "a leg named 'unpinned'" -- --check
  #     an EMPTY override asks for no leg at all rather than switching the pin off: an author who tries
  #     to silence the guard by exporting the variable reds, they do not bypass it.
  build_fixture
  run_fix fail "a leg named 'green'" PGSRC_LEGS_EXPECTED= -- --check

  echo "ci-pgsrc-legs --self-test: $([ $n_fail = 0 ] && echo PASS || echo FAIL) ($n_pass cases, $n_fail failed)"
  return $n_fail
}

MODE=run
case ${1:-} in
  --list)  MODE=list; shift ;;
  --print) MODE=print; shift ;;
  --check) MODE=check; shift ;;
  --legs)  MODE=legs; shift ;;
  --self-test) self_test; exit $? ;;
  '') ;;
  *) echo "usage: scripts/ci-pgsrc-legs.sh [--list|--print|--check|--legs|--self-test]" >&2; exit 2 ;;
esac

LEGS_FILES=$(leg_files)
[ -n "$LEGS_FILES" ] || die "$PGSRC_DIR holds no leg file: integration-pgsrc would run no PostgreSQL-source test and stay green"

case $MODE in
  list)
    while IFS= read -r f; do
      ( unset PGSRC_LEG PGSRC_CMD PGSRC_MAJORS PGSRC_SERVER PGSRC_STRICT PGSRC_UNITS PGSRC_LEGS \
              PGSRC_SKIP_REFUSE PGSRC_PATHS PGSRC_PATH_UNITS pgsrc_leg_env \
              PGSRC_LEG_FILE CMD_WORDS CMD_BIN CMD_ARGS CMD_TESTS
        PGSRC_LEG_FILE=$f
        source "$f"; leg_parse_cmd
        printf '%s\t%s\t%s\n' "${PGSRC_LEG:-?}" "$CMD_BIN" "${PGSRC_MAJORS[*]:-${PGSRC_SERVER:-no server}}" )
    done <<<"$LEGS_FILES"
    ;;
  print)
    each_leg | grep -v '^::' || true
    ;;
  check)
    n=0; seen_legs=" "
    while IFS= read -r f; do
      out=$( ( unset PGSRC_LEG PGSRC_CMD PGSRC_MAJORS PGSRC_SERVER PGSRC_STRICT PGSRC_UNITS PGSRC_LEGS \
                  PGSRC_SKIP_REFUSE PGSRC_PATHS PGSRC_PATH_UNITS pgsrc_leg_env \
                  PGSRC_LEG_FILE CMD_WORDS CMD_BIN CMD_ARGS CMD_TESTS
                PGSRC_LEG_FILE=$f
                source "$f"; leg_check_fields
                printf '%s\t%s\t%s\t%s\n' "$PGSRC_LEG" "$CMD_BIN" "${#CMD_TESTS[@]}" "${PGSRC_MAJORS[*]:-${PGSRC_SERVER:-no server}}" ) ) \
        || die "$f: the leg file is not valid (the ::error:: above says what it is missing)"
      id=${out%%$'\t'*}
      case $seen_legs in *" $id "*) die "two leg files use PGSRC_LEG=$id: their logs would overwrite each other and the skip guard would judge one run twice" ;; esac
      seen_legs+="$id "
      IFS=$'\t' read -r id bin ntests majors <<<"$out"
      printf 'ok: %s (%s, %s named test(s), %s)\n' "$id" "$bin" "$ntests" "$majors"
      n=$((n + 1))
    done <<<"$LEGS_FILES"
    leg_check_pinned "$seen_legs"
    echo "pgsrc legs: $n leg file(s) in $PGSRC_DIR, every field valid"
    ;;
  legs)
    each_leg
    ;;
  run)
    [ -n "${LV_TEST_LOGS:-}" ] \
      || die "LV_TEST_LOGS is empty: the workflow env of .github/workflows/ci.yml carries it, and the job's skip guard judges every log written there"
    [ -s "$CI_MANIFEST" ] || die "$CI_MANIFEST is missing or empty: the build-tests artifact never arrived, so no leg can run"
    # the pinned set again, here in the step itself: --check is the gate that tells the author, this is
    # the job that would otherwise have run one leg fewer and gone green doing it (see leg_check_pinned)
    RUN_IDS=$(leg_ids) || exit 1   # leg_ids already printed the ::error:: that says which file
    leg_check_pinned "$RUN_IDS"
    each_leg
    echo "pgsrc legs: every leg of $PGSRC_DIR ran its named tests for real"
    ;;
esac
