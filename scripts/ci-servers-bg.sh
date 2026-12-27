#!/usr/bin/env bash
# Pull (scripts/ci-compose-pull.sh) and start a job's servers in the background while it downloads its
# binaries; join waits for that (bounded) and fails with its log. State in $RUNNER_TEMP.
#   scripts/ci-servers-bg.sh start <service>... | join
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
    timeout 1200 tail --pid="$pid" -f /dev/null || { echo "::error::the background pull + start (pid $pid) did not end within 1200 s"; cat "$d/servers-bg.log"; exit 1; }
    echo "::group::background pull + start log"; cat "$d/servers-bg.log"; echo "::endgroup::"
    rc=$(cat "$d/servers-bg.rc" 2> /dev/null || echo missing)
    [ "$rc" = 0 ] || { echo "::error::the background pull + start failed (rc $rc): the log above names the image or service"; exit 1; };;
  *) echo "usage: $0 start <service>... | join" >&2; exit 2;;
esac
