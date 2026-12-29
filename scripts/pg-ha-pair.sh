#!/usr/bin/env bash
# Bring ONE PostgreSQL HA pair up, down, or back to a clean start, and print the DSNs that address
# its two sides. The pair is the `pg-ha` profile of docker-compose.test.yml: one primary + one
# streaming physical standby per major (pg17 / pg18 / pg19), the servers the promotion legs of
# tests/pgsrc_failover.rs drive.
#
#   scripts/pg-ha-pair.sh up    <pg17|pg18|pg19>     start the trio and wait for it
#   scripts/pg-ha-pair.sh down  <pg17|pg18|pg19>     remove the trio's containers (volumes kept)
#   scripts/pg-ha-pair.sh reset <pg17|pg18|pg19>     drop the data volumes and bring a fresh trio up
#   scripts/pg-ha-pair.sh status <pg17|pg18|pg19>    state + health of each side
#   scripts/pg-ha-pair.sh dsns  <pg17|pg18|pg19>     the two LAZYVIEW_TEST_PG_HA_*_DSN assignments (and the
#                                                    primary's LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER)
#
# `up` and `reset` print the two DSN assignments on their last lines, so a caller can run them and
# export what comes back (that is how the promotion leg gets its servers). `reset` ENDS WITH A RUNNING
# PAIR rather than an empty project: the standby of a pair that already ran a promotion is a promoted
# node, and a promoted node cannot be promoted again, so "fresh pair" has to mean an addressable one.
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
# promotion leg calls `reset` for the major it runs, which is what keeps the six extra containers off
# every pull request that does not touch the PostgreSQL source. `up` is idempotent — the CI step and a
# developer on the same checkout get the same pair; the job's final `docker compose down -v` takes the
# profile's containers with the rest of its project (compose removes a project's running containers
# whether or not the profile is enabled for that call, checked on this host).
#
# Env:
#   COMPOSE_FILE              the compose file                     (default docker-compose.test.yml)
#   PGHA_PRIMARY_HOST/PORT    where init and standby find the primary (compose interpolates them into
#                             pg_basebackup's conninfo and the standby's primary_conninfo). Unset means
#                             the compose default, the primary's service name, which is right on the
#                             project's own network; on Docker's default bridge (no service DNS) `up`
#                             derives the primary's address itself, since it exists only once the
#                             primary is running. Set it to override either.
#   COMPOSE_PROJECT_NAME      docker compose's own variable: run YOUR pair on a shared host.
#   HA_COMPOSE_FILES          one extra compose override file, for a run that must not add anything to
#                             the host (e.g. `network_mode: bridge` for all three, no project network).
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

compose() {
  local args=(-f "$COMPOSE_FILE_PATH")
  # A developer's own project + network: COMPOSE_PROJECT_NAME is docker compose's own variable, so a
  # shared host runs YOUR pair, not the job's; HA_COMPOSE_FILES adds one override file, which is how you
  # get the trio onto a network that is yours (e.g. `network_mode: bridge`, so no custom network is
  # created at all). CI sets neither: there the job's compose project owns its network.
  [ -n "${HA_COMPOSE_FILES:-}" ] && args+=(-f "$HA_COMPOSE_FILES")
  $DOCKER compose "${args[@]}" --profile pg-ha "$@"
}

container_of() { # <service> -> its container id (empty when compose has no container for it)
  compose ps -aq "$1" 2>/dev/null | head -1
}
field_of() { # <service> <docker inspect format>
  local cid; cid=$(container_of "$1")
  [ -n "$cid" ] && $DOCKER inspect -f "$2" "$cid" 2>/dev/null || true
}

wait_for() { # <what> <limit-s> <poll-s> <predicate returning 0 when satisfied> — dies on the limit
  local what=$1 lim=$2 poll=$3 pred=$4 n=0
  # The condition is what ENDS the wait; the limit only stops it. 0.5 s polling needs bash arithmetic
  # on fractions, so the limit is compared in seconds by awk rather than by integer division.
  while ! $pred; do
    n=$(( n + 1 ))
    if awk -v n="$n" -v p="$poll" -v l="$lim" 'BEGIN { exit !(n * p > l) }'; then
      die "timed out after ${lim}s waiting for $what"
    fi
    sleep "$poll"
  done
}

health_is_healthy() { # a container is "healthy" only while it is also running: docker keeps the last
                      # health verdict on a stopped container, which would pass a health-only check.
  [ "$(field_of "$1" '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}')" = "running healthy" ]
}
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
  wait_for "$svc to become healthy" "$HA_TIMEOUT" "$HA_POLL" "health_is_healthy $svc"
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
  # The primary's container, for a leg that has to act inside it (tests/pgsrc_failover_meta.rs pauses
  # the physical walsender there). Printed only when the trio runs: a pair that is down has none.
  local pc; pc=$(container_of "$PRIMARY")
  [ -z "$pc" ] || printf 'LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER=%s\n' "$pc"
}

pair_up() { # the staged bring-up: each stage on its own condition, so a half-built pair names
            # the stage that is half. Ends by printing the two DSN assignments — the contract a
            # caller (the promotion leg, a developer) runs the test against.
    # CI starts the pair in the middle of a job, whose pull step waited only for its own services' ports.
    # A pair that already runs holds its ports itself.
    state_is "$PRIMARY" running || "$REPO/scripts/ci-reserve-ports.sh" "$PRIMARY" "$STANDBY"
    compose up -d "$PRIMARY" >/dev/null
    wait_healthy "$PRIMARY"
    echo "[$major] $PRIMARY healthy"
    # On the project's own network the standby reaches the primary by its service name (compose DNS).
    # On Docker's DEFAULT bridge there is no such DNS, so a caller that runs the trio there (a shared
    # host, where a project must not create its own network) could not name the primary at all — the
    # address only EXISTS once the primary is running, which is why it is derived here, between the
    # primary's health and the init container that reads it. An explicit PGHA_PRIMARY_HOST always wins.
    if [ -z "${PGHA_PRIMARY_HOST:-}" ] && [ "$(field_of "$PRIMARY" '{{.HostConfig.NetworkMode}}')" = bridge ]; then
      ip=$(field_of "$PRIMARY" '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' | awk 'NF { print; exit }')
      [ -n "$ip" ] || die "$PRIMARY is on the default bridge but has no address to give the standby"
      export PGHA_PRIMARY_HOST=$ip
      echo "[$major] $PRIMARY is on the default bridge (no compose DNS): the pair will use $PGHA_PRIMARY_HOST"
    fi
    compose up -d "$INIT" >/dev/null
    wait_for "$INIT to exit" "$HA_TIMEOUT" "$HA_POLL" "state_is $INIT exited"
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
}


case $cmd in
  dsns) dsns ;;

  status)
    for s in "$PRIMARY" "$INIT" "$STANDBY"; do
      printf '%-24s %s\n' "$s" "$(field_of "$s" '{{.State.Status}}{{if .State.Health}} {{.State.Health.Status}}{{end}} (exit {{.State.ExitCode}})')"
    done
    ;;

  down)
    # -s, not just -f: compose's `rm -f` refuses a RUNNING container and removes only the one-shot init,
    # so a "down" without -s left both servers up — and the pair's whole point is that both go.
    compose rm -s -f "$PRIMARY" "$INIT" "$STANDBY" >/dev/null
    echo "[$major] trio removed (data volumes kept; $0 reset $major to drop them)"
    ;;

  reset)
    # Same -s as `down`, and for the same reason plus one: a container still holding the volume makes the
    # `docker volume rm` below fail with "volume is in use", which is how this first presented.
    compose rm -s -f "$PRIMARY" "$INIT" "$STANDBY" >/dev/null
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
    # Only the ones that EXIST: compose's config declares the pair's volumes whether or not this project
    # ever created them, and `docker volume rm` fails the whole call on a name the daemon does not know
    # ("no such volume") — which a reset of a half-built pair hits, since the init container may have
    # died before the standby's volume was ever made. A volume that DOES exist and still cannot be
    # removed stays an error: that is a container holding it, and the operator needs to hear about it.
    existing=""
    while IFS= read -r v; do
      [ -n "$v" ] || continue
      [ -n "$($DOCKER volume ls -q -f "name=^${v}\$" 2>/dev/null)" ] && existing="$existing $v"
    done <<<"$local_volumes"
    if [ -n "$existing" ]; then
      # shellcheck disable=SC2086 # the list is space-separated by construction, splitting is the point
      $DOCKER volume rm $existing >/dev/null
      echo "[$major] dropped:$existing"
    fi
    # A reset ENDS with a running trio, not with an empty project: the standby of a pair that already
    # ran the promotion is a promoted node, and a promoted node cannot be promoted again, so "give me a
    # fresh pair" has to leave one addressable — which is also all the leg needs before it runs.
    pair_up
    ;;

  up) pair_up ;;

esac
