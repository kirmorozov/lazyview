#!/usr/bin/env bash
# Bring ONE PostgreSQL HA pair up, down, or back to a clean start, and print the DSNs that address
# its two sides. The pair is the `pg-ha` profile of docker-compose.test.yml: one primary + one
# streaming physical standby per major (pg17 / pg18 / pg19), the servers the promotion legs of
# tests/pgsrc_failover.rs drive (H3 / H5 of the pgsrc failover plan).
#
#   scripts/pg-ha-pair.sh up    <pg17|pg18|pg19>     start the trio and wait for it
#   scripts/pg-ha-pair.sh down  <pg17|pg18|pg19>     remove the trio's containers (volumes kept)
#   scripts/pg-ha-pair.sh reset <pg17|pg18|pg19>     down, and drop the trio's data volumes
#   scripts/pg-ha-pair.sh status <pg17|pg18|pg19>    state + health of each side
#   scripts/pg-ha-pair.sh dsns  <pg17|pg18|pg19>     the two LAZYVIEW_TEST_PG_HA_*_DSN assignments
#
# WHY THIS EXISTS SEPARATELY FROM scripts/test-servers.sh. That script owns the MySQL-family matrix,
# where one named service IS one server. A pair is not: the standby's data directory is a COPY of
# the primary's, made by `pg_basebackup` in a one-shot init container BEFORE the standby's own
# postmaster may start, so the trio has an ordering the matrix does not (primary healthy -> init
# exits 0 -> standby healthy). `docker compose up` gets that ordering right through depends_on; what
# it cannot tell you is WHICH step of the trio failed, and a promotion test run against a half-built
# pair proves nothing (#489's lesson, the one scripts/ci-compose-require-up.sh exists for). So each
# stage here is waited on by its own condition, and a failure names the stage and prints its log.
#
# Every wait is a bounded poll on a condition (health status, exit code), never a fixed sleep:
# LV_HA_TIMEOUT seconds at LV_HA_POLL intervals (defaults 300 and 0.5).
#
# The trio is behind a profile, so NO default `docker compose up` and no other CI job starts it; the
# promotion leg calls `up` for the major it runs, which is what keeps the six extra containers off
# every pull request that does not touch the PostgreSQL source. `up` is idempotent — the CI step and
# a developer on the same checkout get the same pair.
#
# Env:
#   COMPOSE_FILE              the compose file                     (default docker-compose.test.yml)
#   PGHA_PRIMARY_HOST/PORT    passed through to init and standby; unset means the compose default,
#                             the primary's service name, which is right on compose's own network.
#                             A caller that runs the trio on a different network (a bridge-mode dev
#                             project on a shared host) sets this to the primary's reachable address.
#   LV_HA_TIMEOUT / LV_HA_POLL  the bounded waits above
#   LV_DOCKER                 the docker binary (default "docker")
set -eo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
COMPOSE_FILE_PATH=${COMPOSE_FILE:-$REPO/docker-compose.test.yml}
DOCKER=${LV_DOCKER:-docker}
HA_TIMEOUT=${LV_HA_TIMEOUT:-300}
HA_POLL=${LV_HA_POLL:-0.5}

die() { echo "pg-ha-pair: $*" >&2; exit 1; }

major=${2:-}
case ${1:-} in up | down | reset | status | dsns) cmd=$1 ;; *)
  die "usage: $0 <up|down|reset|status|dsns> <pg17|pg18|pg19>" ;;
esac
case $major in pg17 | pg18 | pg19) ;; *) die "'$major' is not a pair major (pg17, pg18, pg19)" ;; esac

PRIMARY="$major-ha-primary"
INIT="$major-ha-init"
STANDBY="$major-ha-standby"
# The data volume each side owns, as the compose file names it. `reset` removes exactly these and
# nothing else: a bare `docker compose down -v` would take the single-server grid with it.
PRIMARY_VOLUME=$major-ha-primary
STANDBY_VOLUME=$major-ha-standby

compose() { $DOCKER compose -f "$COMPOSE_FILE_PATH" --profile pg-ha "$@"; }

container_of() { # <service> -> its container id (empty when compose has no container for it)
  compose ps -aq "$1" 2>/dev/null | head -1
}
field_of() { # <service> <docker inspect format>
  local cid; cid=$(container_of "$1")
  [ -n "$cid" ] && $DOCKER inspect -f "$2" "$cid" 2>/dev/null || true
}

wait_for() { # <what> <limit-s> <poll-s> <predicate returning 0 when satisfied>
  local what=$1 lim=$2 poll=$3 pred=$4 waited=0
  # `while ! ...` with a bounded accumulator: the condition is what ends the wait, the limit only
  # stops it. 0.5 s polling needs bash arithmetic on fractions, so the limit is counted in polls.
  local n=0 max=$(( lim / 1 ))
  while ! $pred; do
    n=$(( n + 1 ))
    if awk -v n="$n" -v p="$poll" -v l="$lim" 'BEGIN { exit !(n * p > l) }'; then
      die "timed out after ${lim}s waiting for $what"
    fi
    sleep "$poll"
  done
  [ "$max" -ge 0 ] || true
}

health_is_healthy() { [ "$(field_of "$1" '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}')" = "running healthy"; }
state_is() { [ "$(field_of "$1" '{{.State.Status}}')" = "$2" ]; }

require_running_healthy() { # <service>
  local svc=$1 state
  state=$(field_of "$svc" '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}')
  [ "$state" = "running healthy" ] || {
    echo "--- $svc: '$state' (last logs)" >&2
    compose logs --no-color --tail 25 "$svc" >&2 2>&1 || true
    die "$svc is not running and healthy (it is '$state')"
  }
}

wait_healthy() { # <service> -- bounded wait on the health condition, then the verdict + its log
  local svc=$1
  if ! wait_for "$svc to become healthy" "$HA_TIMEOUT" "$HA_POLL" \
      "health_is_healthy $svc"; then
    : # wait_for died already
  fi
  require_running_healthy "$svc"
}

published_port() { # <service> -> the 127.0.0.1 host port compose publishes for 5432
  compose config --format json 2>/dev/null |
    python3 -c '
import json, sys
cfg = json.load(sys.stdin)
svc = cfg["services"][sys.argv[1]]
for p in svc.get("ports", []):
    target = str(p.get("target", ""))
    if target in ("5432",):
        print(p["published"]); break
else:
    sys.exit(3)
' "$1"
}

dsns() {
  local pp sp
  pp=$(published_port "$PRIMARY") || die "$PRIMARY publishes no 5432 port in $COMPOSE_FILE_PATH"
  sp=$(published_port "$STANDBY") || die "$STANDBY publishes no 5432 port in $COMPOSE_FILE_PATH"
  printf 'LAZYVIEW_TEST_PG_HA_PRIMARY_DSN=postgres://lv:lv@127.0.0.1:%s/lvtest\n' "$pp"
  printf 'LAZYVIEW_TEST_PG_HA_STANDBY_DSN=postgres://lv:lv@127.0.0.1:%s/lvtest\n' "$sp"
}

case $cmd in
  dsns) dsns ;;

  status)
    for s in "$PRIMARY" "$INIT" "$STANDBY"; do
      printf '%-24s %s\n' "$s" "$(field_of "$s" '{{.State.Status}}{{if .State.Health}} {{.State.Health.Status}}{{end}} (exit {{.State.ExitCode}})')"
    done
    ;;

  down)
    compose rm -f "$PRIMARY" "$INIT" "$STANDBY" >/dev/null
    echo "[$major] trio removed (data volumes kept; $0 reset $major to drop them)"
    ;;

  reset)
    compose rm -f "$PRIMARY" "$INIT" "$STANDBY" >/dev/null
    # The named volumes compose created for THIS project, by their resolved names.
    local_volumes=$(compose config --format json 2>/dev/null |
      python3 -c '
import json, sys
cfg = json.load(sys.stdin)
want = {sys.argv[1], sys.argv[2]}
for key, vol in (cfg.get("volumes") or {}).items():
    if key in want:
        print(vol["name"])
' "$PRIMARY_VOLUME" "$STANDBY_VOLUME")
    if [ -n "$local_volumes" ]; then
      # shellcheck disable=SC2086 # one volume name per line, splitting is the point
      $DOCKER volume rm $local_volumes >/dev/null
      echo "[$major] dropped: $(echo "$local_volumes" | tr '\n' ' ')"
    fi
    ;;

  up)
    # Stage by stage, each on its own condition, so a half-built pair says which stage is half.
    compose up -d "$PRIMARY" >/dev/null
    wait_healthy "$PRIMARY"
    echo "[$major] $PRIMARY healthy"
    compose up -d "$INIT" >/dev/null
    if ! wait_for "$INIT to exit" "$HA_TIMEOUT" "$HA_POLL" "state_is $INIT exited"; then :; fi
    rc=$(field_of "$INIT" '{{.State.ExitCode}}')
    [ "$rc" = 0 ] || {
      echo "--- $INIT exited $rc (its logs)" >&2
      compose logs --no-color --tail 30 "$INIT" >&2 2>&1 || true
      die "$INIT exited $rc: the basebackup never completed (replication refused? see its logs above)"
    }
    echo "[$major] $INIT made the standby's base backup"
    compose up -d "$STANDBY" >/dev/null
    wait_healthy "$STANDBY"
    echo "[$major] $STANDBY healthy (streaming, by its healthcheck)"
    dsns
    ;;
esac
