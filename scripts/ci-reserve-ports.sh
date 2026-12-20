#!/usr/bin/env bash
# Keep the runner's own sockets off the host ports docker-compose.test.yml publishes. Those ports are
# fixed and most lie in the ephemeral range (32768-60999), so the kernel can hand one to an outgoing
# connection or a port-0 listener; `docker compose up` then fails with "address already in use" and
# no test runs (run 49822523214, #713).
#
#   scripts/ci-reserve-ports.sh <service>...  reserve every published port, then wait until the ports
#                                             of these services are free
#   scripts/ci-reserve-ports.sh --self-test   run by lint
#
# Called by scripts/ci-compose-pull.sh and scripts/pg-ha-pair.sh. Does nothing outside GitHub Actions.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

COMPOSE=docker-compose.test.yml
WAIT=120 # seconds; a closed connection keeps its port in TIME-WAIT for 60

# compose file on stdin -> "<service> <port or lo-hi>" per published host port, comments skipped
published() {
  awk '{ sub(/(^| )#.*/, "") }
       /^  [A-Za-z0-9_-]+:/ { svc = $1; sub(/:.*/, "", svc) }
       { while (match($0, /127\.0\.0\.1:[0-9-]+:/)) {
           print svc, substr($0, RSTART + 10, RLENGTH - 11)
           $0 = substr($0, RSTART + RLENGTH) } }'
}

# The sockets that block a bind of 127.0.0.1 on one of the ports $1 ("33084|33097"): those on loopback
# or on every address. A connection from the host's own IP does not block it, so it is not listed.
holders() {
  sudo ss -tanpH | awk -v ports="$1" '
    $4 ~ "^(127[.]0[.]0[.]1|0[.]0[.]0[.]0|[*]|[[]::(ffff:127[.]0[.]0[.]1)?[]]):(" ports ")$"'
}

if [ "${1:-}" = --self-test ]; then
  derived=$(published <"$COMPOSE" | cut -d' ' -f2 | sort)
  grepped=$(grep -vE '^ *#' "$COMPOSE" | grep -oE '"([0-9.]+:)?[0-9]{4,5}(-[0-9]+)?:[0-9-]+"' |
    awk -F: '{ gsub(/"/, ""); print $(NF - 1) }' | sort)
  [ -n "$derived" ] && [ "$derived" = "$grepped" ] || {
    echo "FAIL: the derived ports are not the published ports of $COMPOSE:"
    diff <(echo "$derived") <(echo "$grepped") || true
    exit 1
  }
  sample=$'services:\n  a:\n    ports: ["127.0.0.1:33001:3306"]\n    # ports: ["127.0.0.1:33002:3306"]'
  got=$(published <<<"$sample")
  [ "$got" = "a 33001" ] || { echo "FAIL: the sample derives '$got', want 'a 33001'"; exit 1; }
  echo "ci-reserve-ports --self-test: PASS ($(wc -l <<<"$derived") port entries)"
  exit 0
fi

[ "${GITHUB_ACTIONS:-}" = true ] || exit 0

all=$(published <"$COMPOSE")
sudo sysctl -w "net.ipv4.ip_local_reserved_ports=$(cut -d' ' -f2 <<<"$all" | sort -n | paste -sd,)"

ports=$(for s in "$@"; do awk -v s="$s" '$1 == s { print $2 }' <<<"$all"; done |
  while read -r p; do seq "${p%-*}" "${p#*-}"; done | paste -sd'|')
end=$((SECONDS + WAIT)) seen=
while :; do
  held=$(holders "$ports")
  [ -n "$held" ] || break
  [ "$held" = "$seen" ] || printf 'ci-reserve-ports: waiting for a port of %s, held by:\n%s\n' "$*" "$held"
  seen=$held
  [ "$SECONDS" -lt "$end" ] || {
    echo "::error::ci-reserve-ports: a port of $* is still held after ${WAIT}s (the ss lines above name it and its holder)"
    exit 1
  }
  sleep 1 # bounded by WAIT: the end of TIME-WAIT is no event a script can wait on
done
echo "ci-reserve-ports: free for $*: ${ports:-nothing, they publish no port of $COMPOSE}"
