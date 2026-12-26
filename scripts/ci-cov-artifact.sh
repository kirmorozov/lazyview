#!/usr/bin/env bash
# #<this-pr>: download the cov-bins artifact of the nightly coverage run with a bounded retry loop,
# so a slow GitHub artifact download (run 50786589354, job "coverage (mysql group, shard E)": both
# the step and its retry TIMED OUT after 5 minutes) costs retries instead of the whole cell.
#
#   scripts/ci-cov-artifact.sh [--self-test] <run-id> <artifact-name> <dest-dir>
#
# What it does, in order:
#   1. THREE bounded download attempts of <artifact-name> from run <run-id> into <dest-dir>, each
#      bounded by LV_COV_ARTIFACT_TIMEOUT seconds (default 480 = 8 min, above the 5 min the
#      actions/download-artifact steps had, so a slow download gets to finish instead of being
#      killed at the step's timeout);
#   2. between attempts, a growing pause: LV_COV_ARTIFACT_PAUSE seconds (default 10) times the
#      attempt number (10 s, 20 s, 30 s) -- a growing pause, not a fixed one, so a backlog that
#      clears in a minute is not hammered;
#   3. after the third failure, an ::error:: naming the artifact and the run, exit 1.
#
# Exit codes:
#   0  the artifact was downloaded into <dest-dir>;
#   1  all three attempts failed (the job must fail loudly: a cell that could not get its
#      binaries must never pass empty);
#   2  usage error (a workflow bug).
#
# Env:
#   LV_COV_ARTIFACT_TIMEOUT  seconds per download attempt     (default 480)
#   LV_COV_ARTIFACT_PAUSE    base pause between attempts      (default 10; attempt n waits n*this)
#   LV_GH                    the gh binary                    (default "gh"; the --self-test seam)
#   GH_TOKEN                 the GitHub token (actions: read) (the workflow sets this)
#
# Run by every coverage.yml job that downloads the cov-bins artifact, in place of the
# actions/download-artifact pair (initial + one retry): the script IS the retry loop.
# `scripts/ci-cov-artifact.sh --self-test` runs the scenarios against a stubbed gh (no network);
# the lint job runs it, so this gate's own logic cannot regress silently.
set -uo pipefail

TIMEOUT=${LV_COV_ARTIFACT_TIMEOUT:-480}
PAUSE=${LV_COV_ARTIFACT_PAUSE:-10}
GH=${LV_GH:-gh}
MAX_ATTEMPTS=3

usage() {
  echo "usage: scripts/ci-cov-artifact.sh [--self-test] <run-id> <artifact-name> <dest-dir>" >&2
  echo "       (the header of this script documents the env and the exit codes)" >&2
}

# One bounded download attempt. `timeout` kills gh if it exceeds LV_COV_ARTIFACT_TIMEOUT.
download_attempt() { # <run-id> <artifact-name> <dest-dir>
  local run_id=$1 name=$2 dest=$3 rc=0
  mkdir -p "$dest"
  timeout "$TIMEOUT" "$GH" run download "$run_id" -n "$name" -D "$dest" || rc=$?
  if [ "$rc" = 124 ]; then
    echo "::error::gh run download of '$name' from run $run_id was killed after ${TIMEOUT}s (LV_COV_ARTIFACT_TIMEOUT): the artifact download stalled" >&2
  elif [ "$rc" != 0 ]; then
    echo "ci-cov-artifact: attempt for '$name' from run $run_id failed (rc=$rc)" >&2
  fi
  return "$rc"
}

# ---------------------------------------------------------------------------------------------
# --self-test: the cases this script decides on, through a generated stub gh, so the retry rule
# and the fail-clearly rule are checked with no network. Same shape as scripts/ci-compose-pull.sh
# --self-test: a recursive `bash "$0"` with LV_GH pointed at the stub.
# The stub reads LV_STUB_DIR:
#   downloads          the stub's own attempt counter
#   download.fail.<n>  exists: download attempt n fails
# ---------------------------------------------------------------------------------------------
self_test() {
  local self dir n_pass=0 n_fail=0 rc out
  self=${BASH_SOURCE[0]}
  dir=$(mktemp -d "${TMPDIR:-/tmp}/lv-cov-artifact-selftest.XXXXXX") || return 2
  # shellcheck disable=SC2317  # the stub is generated and run by the cases below
  cat >"$dir/gh" <<'STUB'
#!/usr/bin/env bash
d=${LV_STUB_DIR:?stub gh: LV_STUB_DIR unset}
# gh run download <run-id> -n <name> -D <dir>
[ "$1 $2" = "run download" ] || { echo "stub gh: unexpected call: $*" >&2; exit 64; }
n=0; [ -f "$d/downloads" ] && n=$(cat "$d/downloads")
n=$((n + 1)); printf '%s\n' "$n" >"$d/downloads"
if [ -f "$d/download.fail.$n" ]; then
  echo "HTTP 404: Not Found" >&2
  exit 1
fi
# a successful download: drop the expected tarball into the dest dir
while [ $# -gt 0 ]; do
  case "$1" in
    -D) dest=$2; shift 2 ;;
    *) shift ;;
  esac
done
mkdir -p "$dest"
printf 'fake tarball\n' > "$dest/cov-bins.tar.zst"
exit 0
STUB
  chmod +x "$dir/gh"

  reset() { rm -f "$dir"/downloads "$dir"/download.fail.*; }
  run_case() { # <name> <expected rc> <setup fn>
    local name=$1 want=$2 setup=$3
    reset
    $setup
    out=$(LV_STUB_DIR="$dir" LV_GH="$dir/gh" LV_COV_ARTIFACT_TIMEOUT=10 LV_COV_ARTIFACT_PAUSE=1 \
          bash "$self" 12345 cov-bins "$dir/dest" 2>&1); rc=$?
    if [ "$rc" = "$want" ]; then
      n_pass=$((n_pass + 1)); echo "ok   $name (rc $rc)"
    else
      n_fail=$((n_fail + 1)); echo "FAIL $name: rc $rc, want $want"
      sed 's/^/     | /' <<<"$out"
    fi
    LAST_OUT=$out
    LAST_DOWNLOADS=$([ -f "$dir/downloads" ] && cat "$dir/downloads" || echo 0)
  }
  # The scenario setups.
  s_first_ok()  { :; }                                              # no failing attempt
  s_second_ok() { : >"$dir/download.fail.1"; }                      # the retry is what delivers it
  s_third_ok()  { : >"$dir/download.fail.1"; : >"$dir/download.fail.2"; }  # the third attempt delivers
  s_gone()      { : >"$dir/download.fail.1"; : >"$dir/download.fail.2"; : >"$dir/download.fail.3"; }

  run_case "first download ok"                  0 s_first_ok
  [ "$LAST_DOWNLOADS" = 1 ] || { echo "FAIL first download ok: it downloaded $LAST_DOWNLOADS times, want 1"; n_fail=$((n_fail + 1)); }
  run_case "first fails, second delivers"       0 s_second_ok
  [ "$LAST_DOWNLOADS" = 2 ] || { echo "FAIL retry: it downloaded $LAST_DOWNLOADS times, want 2"; n_fail=$((n_fail + 1)); }
  run_case "first two fail, third delivers"     0 s_third_ok
  [ "$LAST_DOWNLOADS" = 3 ] || { echo "FAIL third attempt: it downloaded $LAST_DOWNLOADS times, want 3"; n_fail=$((n_fail + 1)); }
  run_case "all three fail"                     1 s_gone
  [ "$LAST_DOWNLOADS" = 3 ] || { echo "FAIL all fail: it downloaded $LAST_DOWNLOADS times, want 3 (exactly three attempts, no more)"; n_fail=$((n_fail + 1)); }
  case $LAST_OUT in
    *"::error::"*"cov-bins"*"12345"*) ;;
    *) echo "FAIL all three fail: the error must name the artifact and the run"; n_fail=$((n_fail + 1));;
  esac

  # Usage errors: exit 2, never a silent success.
  reset
  out=$(LV_STUB_DIR="$dir" LV_GH="$dir/gh" bash "$self" 2>&1); rc=$?
  if [ "$rc" = 2 ]; then
    n_pass=$((n_pass + 1)); echo "ok   no arguments (rc 2)"
  else
    n_fail=$((n_fail + 1)); echo "FAIL no arguments: rc $rc, want 2"; sed 's/^/     | /' <<<"$out"
  fi

  out=$(LV_STUB_DIR="$dir" LV_GH="$dir/gh" bash "$self" 12345 2>&1); rc=$?
  if [ "$rc" = 2 ]; then
    n_pass=$((n_pass + 1)); echo "ok   too few arguments (rc 2)"
  else
    n_fail=$((n_fail + 1)); echo "FAIL too few arguments: rc $rc, want 2"; sed 's/^/     | /' <<<"$out"
  fi

  rm -rf "$dir"
  if [ "$n_fail" = 0 ]; then
    echo "ci-cov-artifact --self-test: PASS (${n_pass} cases)"
    return 0
  fi
  echo "ci-cov-artifact --self-test: FAIL (${n_fail} of $((n_pass + n_fail)) cases)"
  return 1
}

# ---------------------------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------------------------
if [ "${1:-}" = --self-test ]; then
  self_test
  exit $?
fi

if [ $# -ne 3 ]; then
  echo "::error::ci-cov-artifact: expected <run-id> <artifact-name> <dest-dir>, got $# arguments" >&2
  usage
  exit 2
fi

run_id=$1
artifact_name=$2
dest_dir=$3

echo "ci-cov-artifact: downloading '$artifact_name' from run $run_id into $dest_dir (up to $MAX_ATTEMPTS attempts, ${TIMEOUT}s each)"

for attempt in $(seq 1 $MAX_ATTEMPTS); do
  if [ "$attempt" -gt 1 ]; then
    pause=$((PAUSE * (attempt - 1)))
    echo "ci-cov-artifact: attempt $attempt of $MAX_ATTEMPTS after a ${pause}s pause"
    sleep "$pause"
  else
    echo "ci-cov-artifact: attempt $attempt of $MAX_ATTEMPTS"
  fi
  if download_attempt "$run_id" "$artifact_name" "$dest_dir"; then
    echo "ci-cov-artifact: '$artifact_name' from run $run_id downloaded on attempt $attempt"
    exit 0
  fi
done

echo "::error::ci-cov-artifact: '$artifact_name' from run $run_id could not be downloaded after $MAX_ATTEMPTS attempts (each bounded by ${TIMEOUT}s): the cell cannot run without its binaries" >&2
exit 1
