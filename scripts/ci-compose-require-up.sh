#!/usr/bin/env bash
# #489: prove every compose service a CI job needs is actually UP, before that job runs a single
# test. The step that starts the servers can lose a service quietly -- and did: in runs 46880663529
# and 46915860639 of #481 the chaos cell's `docker compose up -d --quiet-pull mariadb106 toxiproxy`
# died on a ghcr.io manifest EOF, and the cell went on running its chaos suites with no proxy at all
# ("GET /version of the toxiproxy API ... is the container up?", every test red in 0 s). A suite run
# against a service that never started proves nothing, so this script is the gate: no verdict from a
# server this script did not see running and healthy means the job stops here.
#
#   scripts/ci-compose-require-up.sh [--self-test] [--timeout <sec>] <service>...
#
# Reads the calling job's compose env (COMPOSE_FILE, COMPOSE_PROFILES, COMPOSE_PROJECT), so the
# services are named exactly as the job's `docker compose up` names them.
#
# What "up" means, per service (the same bar `docker compose up --wait` holds, checked a second
# time from the outside, so a step that skipped --wait or raced it cannot pass):
#   * compose has a container for the service (`docker compose ps -aq`),
#   * that container is `running`,
#   * and its health is `healthy` -- or `none`, for a service with no healthcheck. Every server in
#     docker-compose.test.yml has one, and toxiproxy's runs `/toxiproxy-cli list` against the API,
#     so `healthy` here is the same fact the chaos step would otherwise discover in 0 s of failures.
# A service that is `created` or `starting` gets the bounded wait (LV_COMPOSE_UP_TIMEOUT, default
# 120 s, polled every LV_COMPOSE_UP_POLL seconds -- the condition itself, never a fixed window). A
# service that is already `exited`, `dead`, `restarting` or `paused` fails immediately: waiting for
# that is how a cell ends up testing against nothing.
#
# On failure: one `::error::` line per bad service naming service, image, container and state, then
# the container's last log lines, so the reason is in the log without opening the runner. It judges
# EVERY named service before failing, because a cell that lost two of them should say both.
#
# Exit codes:
#   0  every named service is up;
#   1  at least one is not (the job must not run tests);
#   2  usage (no service named).
#
# Env (bounded):
#   LV_COMPOSE_UP_TIMEOUT  seconds to wait for a starting service   (default 120)
#   LV_COMPOSE_UP_POLL     seconds between checks                   (default 0.5)
#   LV_DOCKER              the docker binary                        (default "docker"; the self-test seam)
#
# `scripts/ci-compose-require-up.sh --self-test` runs the cases against a stubbed docker (no
# containers, no network); the lint job runs it, so this gate's own logic cannot regress silently.
set -uo pipefail

UP_TIMEOUT=${LV_COMPOSE_UP_TIMEOUT:-120}
UP_POLL=${LV_COMPOSE_UP_POLL:-0.5}
DOCKER=${LV_DOCKER:-docker}

compose() { "$DOCKER" compose "$@"; }

usage() {
  echo "usage: scripts/ci-compose-require-up.sh [--self-test] [--timeout <sec>] <service>..." >&2
  echo "       (the header of this script documents the env and the exit codes)" >&2
}

# The container compose has for a service, whatever project name the runner used (compose's own ps,
# not a guessed name -- the shape the cluster lanes already use).
container_of() { compose ps -aq "$1" 2>/dev/null | head -1; }

# <container> -> "<status>|<health>|<exit code>", health `none` when the image declares no healthcheck.
state_of() {
  "$DOCKER" inspect -f '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}|{{.State.ExitCode}}' "$1" 2>/dev/null
}

image_of_service() { compose config --images "$1" 2>/dev/null | head -1; }

# One service's verdict: echoes a reason on stderr when it is not up, returns 0 when it is.
# `created` / `starting` / `health: starting` are the states worth waiting for; every other
# non-running state is final and fails now.
judge_once() { # <service> <image> -> 0 up | 1 not up | 3 still starting (wait)
  local s=$1 img=$2 cid state status health
  cid=$(container_of "$s")
  if [ -z "$cid" ]; then
    echo "::error::service ${s}: no container at all (image ${img}): docker compose never created it" >&2
    return 1
  fi
  state=$(state_of "$cid")
  if [ -z "$state" ]; then
    echo "::error::service ${s}: container ${cid} is gone (docker inspect knows nothing about it)" >&2
    return 1
  fi
  status=${state%%|*}
  health=$(cut -d'|' -f2 <<<"$state")
  case "$status" in
    running)
      case "$health" in
        healthy) return 0 ;;
        none)    return 0 ;;
        starting) return 3 ;;
        *) echo "::error::service ${s}: container ${cid} (image ${img}) is running but its health is '${health}'" >&2; return 1 ;;
      esac ;;
    created)   return 3 ;;
    restarting|paused)
      echo "::error::service ${s}: container ${cid} (image ${img}) is '${status}': it never settles into running, waiting cannot help" >&2
      return 1 ;;
    *) echo "::error::service ${s}: container ${cid} (image ${img}) is '${status}', not running" >&2; return 1 ;;
  esac
}

# The bounded wait for the condition itself: poll until judge_once says up (or says it never will).
wait_up() { # <service> <image>
  local s=$1 img=$2 rc deadline=$((SECONDS + UP_TIMEOUT))
  while :; do
    judge_once "$s" "$img" && return 0
    rc=$?
    [ "$rc" = 3 ] || return 1
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "::error::service ${s}: still not up after ${UP_TIMEOUT}s of waiting (LV_COMPOSE_UP_TIMEOUT) -- the container never became running+healthy" >&2
      return 1
    fi
    sleep "$UP_POLL"
  done
}

# The container's own last words, for the log. Nothing to show for a service compose never created.
dump_logs() {
  local s=$1
  [ -n "$(container_of "$s")" ] || return 0
  echo "  last 20 log lines of ${s}:"
  compose logs --tail 20 --no-color "$s" 2>&1 | sed 's/^/    | /'
}

# ---------------------------------------------------------------------------------------------
# --self-test: the states this gate decides on, through a generated stub docker. The stub reads
# LV_STUB_DIR: cid.<service> (the container id, absent: no container), state.<cid> (the inspect
# line), image.<service>, log.<service>, and flip.<cid> (how many checks still answer `starting`
# before state.<cid> is used -- the bounded wait's own case).
# ---------------------------------------------------------------------------------------------
self_test() {
  local self dir n_pass=0 n_fail=0 rc out
  self=${BASH_SOURCE[0]}
  dir=$(mktemp -d "${TMPDIR:-/tmp}/lv-compose-up-selftest.XXXXXX") || return 2
  # shellcheck disable=SC2317  # generated stub, run by the cases below
  cat >"$dir/docker" <<'STUB'
#!/usr/bin/env bash
d=${LV_STUB_DIR:?stub docker: LV_STUB_DIR unset}
case "$1 $2" in
  "compose ps")
    svc=${@: -1}
    [ -f "$d/cid.$svc" ] && { cat "$d/cid.$svc"; echo; }
    exit 0 ;;
  "compose config")
    s=${@: -1}
    [ -f "$d/image.$s" ] || { echo "no such service: $s" >&2; exit 15; }
    cat "$d/image.$s"; exit 0 ;;
  "compose logs")
    s=${@: -1}
    [ -f "$d/log.$s" ] && cat "$d/log.$s"
    exit 0 ;;
  "image inspect") exit 0 ;;
esac
if [ "$1" = inspect ]; then
  cid=${@: -1}
  [ -f "$d/state.$cid" ] || exit 1
  if [ -f "$d/flip.$cid" ]; then
    n=$(cat "$d/flip.$cid")
    if [ "$n" -gt 0 ]; then
      printf '%s\n' "$((n - 1))" >"$d/flip.$cid"
      printf 'created|none|0\n'
      exit 0
    fi
  fi
  cat "$d/state.$cid"
  exit 0
fi
echo "stub docker: unexpected call: $*" >&2
exit 64
STUB
  chmod +x "$dir/docker"

  reset() { rm -f "$dir"/cid.* "$dir"/state.* "$dir"/flip.* "$dir"/log.*; }
  run_case() { # <name> <expected rc> <setup fn> [extra args...]
    local name=$1 want=$2 setup=$3; shift 3
    reset
    printf 'ghcr.io/shopify/toxiproxy:2.13.0\n' >"$dir/image.toxiproxy"
    $setup
    out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" LV_COMPOSE_UP_TIMEOUT=3 LV_COMPOSE_UP_POLL=0.05 \
          bash "$self" "$@" toxiproxy 2>&1); rc=$?
    if [ "$rc" = "$want" ]; then
      n_pass=$((n_pass + 1)); echo "ok   $name (rc $rc)"
    else
      n_fail=$((n_fail + 1)); echo "FAIL $name: rc $rc, want $want"; sed 's/^/     | /' <<<"$out"
    fi
    LAST_OUT=$out
  }
  up_healthy()  { printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'running|healthy|0\n' >"$dir/state.abc123"; }
  up_nohealth() { printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'running|none|0\n' >"$dir/state.abc123"; }
  no_container(){ :; }
  crashed()     { printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'exited|none|1\n' >"$dir/state.abc123"; printf 'toxiproxy: bind: address already in use\n' >"$dir/log.toxiproxy"; }
  sick()        { printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'running|unhealthy|0\n' >"$dir/state.abc123"; }
  restarting()  { printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'restarting|none|0\n' >"$dir/state.abc123"; }
  then_healthy(){ printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'running|healthy|0\n' >"$dir/state.abc123"; printf '3\n' >"$dir/flip.abc123"; }
  stays_starting(){ printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'created|none|0\n' >"$dir/state.abc123"; printf '999999\n' >"$dir/flip.abc123"; }

  run_case "running + healthy"          0 up_healthy
  run_case "running, no healthcheck"    0 up_nohealth
  run_case "becomes healthy (waits)"    0 then_healthy
  run_case "no container at all"        1 no_container
  case $LAST_OUT in
    *"::error::"*"toxiproxy"*"ghcr.io/shopify/toxiproxy:2.13.0"*) ;;
    *) echo "FAIL no container: the error must name the service and its image"; n_fail=$((n_fail + 1));;
  esac
  run_case "exited container"           1 crashed
  case $LAST_OUT in *"bind: address already in use"*) ;; *) echo "FAIL exited: the container's last log lines must be in the output"; n_fail=$((n_fail + 1));; esac
  run_case "unhealthy"                  1 sick
  run_case "restarting"                 1 restarting
  run_case "stuck starting"             1 stays_starting

  # two services: both judged, both reported, one failure
  reset
  printf 'ghcr.io/shopify/toxiproxy:2.13.0\n' >"$dir/image.toxiproxy"
  printf 'mariadb:11.4.14\n' >"$dir/image.mariadb106"
  printf 'abc123\n' >"$dir/cid.toxiproxy"; printf 'running|healthy|0\n' >"$dir/state.abc123"
  printf 'def456\n' >"$dir/cid.mariadb106"; printf 'exited|none|1\n' >"$dir/state.def456"
  printf 'mariadbd: Got error: Disk full\n' >"$dir/log.mariadb106"
  out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" LV_COMPOSE_UP_TIMEOUT=3 LV_COMPOSE_UP_POLL=0.05 \
        bash "$self" toxiproxy mariadb106 2>&1); rc=$?
  if [ "$rc" = 1 ] && [[ $out == *"mariadb106"* ]] && [[ $out == *"Disk full"* ]] && [[ $out == *"up toxiproxy"* ]]; then
    n_pass=$((n_pass + 1)); echo "ok   both services judged, the good one and the bad one (rc 1)"
  else
    n_fail=$((n_fail + 1)); echo "FAIL two services: rc $rc, want 1 (the healthy one reported up, the bad one named with its log)"; sed 's/^/     | /' <<<"$out"
  fi

  # no service named at all is a usage error, never a silent green
  out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" bash "$self" 2>&1); rc=$?
  if [ "$rc" = 2 ]; then
    n_pass=$((n_pass + 1)); echo "ok   no service named (rc 2)"
  else
    n_fail=$((n_fail + 1)); echo "FAIL no service named: rc $rc, want 2"; sed 's/^/     | /' <<<"$out"
  fi

  rm -rf "$dir"
  if [ "$n_fail" = 0 ]; then
    echo "ci-compose-require-up --self-test: PASS (${n_pass} cases)"
    return 0
  fi
  echo "ci-compose-require-up --self-test: FAIL (${n_fail} of $((n_pass + n_fail)) cases)"
  return 1
}

# ---------------------------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------------------------
if [ "${1:-}" = --self-test ]; then
  self_test
  exit $?
fi

services=()
while [ $# -gt 0 ]; do
  case "$1" in
    --timeout)
      [ $# -ge 2 ] || { echo "ci-compose-require-up: --timeout needs a value" >&2; exit 2; }
      UP_TIMEOUT=$2
      shift 2
      ;;
    -*) echo "ci-compose-require-up: unknown option $1" >&2; usage; exit 2 ;;
    *) services+=("$1"); shift ;;
  esac
done
if [ "${#services[@]}" = 0 ]; then
  echo "::error::ci-compose-require-up: no service named (the job must name what it starts)" >&2
  usage
  exit 2
fi

bad=0
for s in "${services[@]}"; do
  img=$(image_of_service "$s")
  [ -n "$img" ] || img="(unknown: docker compose config has no image for it)"
  if wait_up "$s" "$img"; then
    echo "  up ${s}: ${img}"
  else
    dump_logs "$s"
    bad=1
  fi
done
if [ "$bad" = 1 ]; then
  echo "::error::#489: a required compose service is not up, so no test may run in this job (a suite against a server that never started proves nothing)" >&2
  exit 1
fi
echo "ci-compose-require-up: ${#services[@]} service(s) up: ${services[*]}"
