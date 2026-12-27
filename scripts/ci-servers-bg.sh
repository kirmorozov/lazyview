#!/usr/bin/env bash
# The servers of a CI run job, pulled and started IN THE BACKGROUND while the job downloads and unpacks
# its test-binary archive (owner 2026-12-27: "we can start download, and get docker images/servers at the
# same time"): none of the three waits for another, and the job joins the servers only right before its
# first test.
#
#   scripts/ci-servers-bg.sh start <service>...   pull (scripts/ci-compose-pull.sh, its one bounded retry,
#                                                 at most 15 min as the pull step had) then
#                                                 `docker compose up -d --quiet-pull`, detached; returns at once
#   scripts/ci-servers-bg.sh join                 waits for that background run to end (bounded), prints its
#                                                 log and fails with it when the pull or the start failed
#
# The job's own wait step then runs `docker compose up -d --wait` as before, and its stop step still runs
# on always(), so a failed background start leaves nothing behind. The state lives in $RUNNER_TEMP
# (servers-bg.pid / .rc / .log), which every runner provides.
set -euo pipefail
d=${RUNNER_TEMP:?RUNNER_TEMP is not set (a GitHub Actions runner sets it)}
case ${1:-} in
  start)
    shift; [ $# -ge 1 ] || { echo "usage: $0 start <service>..." >&2; exit 2; }
    rm -f "$d/servers-bg.rc"
    setsid nohup bash -c 'timeout 900 scripts/ci-compose-pull.sh "$@" && docker compose up -d --quiet-pull "$@"; echo $? > "$0/servers-bg.rc"' \
      "$d" "$@" > "$d/servers-bg.log" 2>&1 < /dev/null &
    echo $! > "$d/servers-bg.pid"
    echo "pulling + starting in the background (pid $!): $*";;
  join)
    pid=$(cat "$d/servers-bg.pid")
    # the event itself: tail returns when the process ends; bounded by the pull's 900 s + the start
    timeout 1200 tail --pid="$pid" -f /dev/null || { echo "::error::the background pull + start (pid $pid) did not end within 1200 s"; cat "$d/servers-bg.log"; exit 1; }
    echo "::group::background pull + start log"; cat "$d/servers-bg.log"; echo "::endgroup::"
    rc=$(cat "$d/servers-bg.rc" 2> /dev/null || echo missing)
    [ "$rc" = 0 ] || { echo "::error::the background pull + start failed (rc $rc): the log above names the image or service"; exit 1; };;
  *) echo "usage: $0 start <service>... | join" >&2; exit 2;;
esac
