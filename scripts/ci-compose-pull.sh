#!/usr/bin/env bash
# #489: pull the images a CI job's compose services need, with ONE bounded retry, so a transient
# registry error costs one retry instead of a whole CI cell.
#
# The failure this exists for (runs 46880663529 and 46915860639 of #481, integration mariadb group
# shard CHAOS-mariadb106): the cell's `docker compose up -d --quiet-pull mariadb106 toxiproxy` died
# on `toxiproxy Error Get "https://ghcr.io/v2/shopify/toxiproxy/manifests/sha256:5d3dae...": EOF`
# -- a dropped manifest GET, nothing to do with the PR -- and the cell spent the rest of its life
# failing chaos tests against a proxy that never existed. Same shape as #458 for the artifact
# download: ONE bounded retry of the network operation, then a clear failure.
#
#   scripts/ci-compose-pull.sh [--self-test] <service>...
#
# Reads the calling job's compose env (COMPOSE_FILE, COMPOSE_PROFILES, COMPOSE_PROJECT), so it pulls
# exactly the services that job starts and nothing else: name the services the job's
# `docker compose up` names.
#
# What it does, in order:
#   1. resolves every service's image with `docker compose config --images` (offline: compose is the
#      one source of the pins, this script holds no image name), so a failure can name the IMAGE and
#      not only the service;
#      then reserves the test servers' host ports (scripts/ci-reserve-ports.sh) and drops a Docker Hub
#      login that is refused (scripts/ci-docker-login.sh), before the first pull;
#   2. ONE `docker compose pull <services>`, bounded by LV_COMPOSE_PULL_TIMEOUT (default 600 s);
#   3. if that failed, ONE bounded wait for the registry to answer again: each image's registry host
#      is probed at https://<host>/v2/ every LV_COMPOSE_PROBE_POLL seconds (default 2) until every
#      one answers with ANY HTTP status (the failure mode here is a dropped connection, not a 4xx,
#      so a 401 from an anonymous /v2/ probe means "the registry is answering again") -- or until
#      LV_COMPOSE_REGISTRY_WAIT seconds (default 60) have passed. That bound is what keeps a retry
#      from becoming a stall;
#   4. ONE more pull: the retry. No third attempt -- a registry still broken after two pulls and a
#      wait is an infra failure a human has to look at, and the run must say so;
#   5. asserts every image is now in the local store (`docker image inspect`). Anything missing gets
#      an `::error::` line naming service, image and registry host, and the script exits 1: the job
#      stops here, before a server starts and long before a test runs against nothing.
#
# Exit codes:
#   0  every service's image is in the local store;
#   1  the retry did not deliver one or more images (registry-side: no tests may run);
#   2  usage, or compose knows no image for a named service (a workflow bug, not a registry one).
#
# Env (every one bounded; the defaults are what CI runs with):
#   LV_COMPOSE_PULL_TIMEOUT   seconds per pull attempt     (default 600)
#   LV_COMPOSE_REGISTRY_WAIT  seconds of the registry wait (default 60)
#   LV_COMPOSE_PROBE_POLL     seconds between probes       (default 2)
#   LV_DOCKER                 the docker binary            (default "docker"; the --self-test seam)
#
# Run by every ci.yml job that starts compose servers, before its first `docker compose up`.
# `scripts/ci-compose-pull.sh --self-test` runs the scenarios above against a stubbed docker (no
# registry, no containers); the lint job runs it, so this gate's own logic cannot regress silently.
set -uo pipefail

PULL_TIMEOUT=${LV_COMPOSE_PULL_TIMEOUT:-600}
REGISTRY_WAIT=${LV_COMPOSE_REGISTRY_WAIT:-60}
PROBE_POLL=${LV_COMPOSE_PROBE_POLL:-2}
DOCKER=${LV_DOCKER:-docker}

compose() { "$DOCKER" compose "$@"; }

usage() {
  echo "usage: scripts/ci-compose-pull.sh [--self-test] <service>..." >&2
  echo "       (the header of this script documents the env and the exit codes)" >&2
}

# The registry host of an image reference: the first path component when it carries a dot or a port
# (ghcr.io/shopify/toxiproxy, localhost:5000/x), docker.io otherwise (percona/percona-server:8.4.11).
# A name without a slash has no such component: the dots and the colon of mysql:8.4.13 are its tag's.
registry_of() {
  local first=${1%%/*}
  [ "$first" != "$1" ] || first=
  case "$first" in
    *.* | *:*) printf '%s\n' "$first" ;;
    *) printf 'docker.io\n' ;;
  esac
}

# Did the registry answer? Any HTTP status counts as an answer (see the header); 000 is curl's "no
# HTTP response at all" -- the EOF / connection-refused class this bounded wait exists for.
# LV_COMPOSE_REGISTRY_PROBE replaces the probe with a command (the --self-test seam, so the
# self-test needs no network); it gets the host as $1 and answers 0 for "the registry is up".
registry_answers() {
  local host=$1 code
  if [ -n "${LV_COMPOSE_REGISTRY_PROBE:-}" ]; then
    "$LV_COMPOSE_REGISTRY_PROBE" "$host"
    return $?
  fi
  [ "$host" != docker.io ] || host=registry-1.docker.io   # docker.io redirects to the web site
  code=$(curl -sS -o /dev/null -m 5 -w '%{http_code}' "https://$host/v2/" 2>/dev/null) || code=000
  [ -n "$code" ] && [ "$code" != 000 ]
}

# One bounded pull attempt. --quiet keeps the per-layer progress out of the job log (the same reason
# every `up` here passes --quiet-pull); compose still prints the error lines when a pull fails.
pull_attempt() {
  local rc=0
  timeout "$PULL_TIMEOUT" "$DOCKER" compose pull --quiet "$@" || rc=$?
  if [ "$rc" = 124 ]; then
    echo "::error::docker compose pull was killed after ${PULL_TIMEOUT}s (LV_COMPOSE_PULL_TIMEOUT): the registry never finished answering" >&2
  fi
  return "$rc"
}

image_present() { "$DOCKER" image inspect "$1" >/dev/null 2>&1; }

# ---------------------------------------------------------------------------------------------
# --self-test: the cases this script decides on, through a generated stub docker, so the retry rule
# and the fail-clearly rule are checked with no registry and no container. Same shape as
# scripts/chaos-gate.sh --self-test: a recursive `bash "$0"` with LV_DOCKER pointed at the stub.
# The stub reads LV_STUB_DIR:
#   image.<service>   what `compose config --images <service>` prints
#   pull.fail.<n>     exists: pull attempt n fails (a manifest EOF on the stub's registry)
#   have              the images `docker image inspect` finds in the local store
#   pulls             the stub's own attempt counter
# ---------------------------------------------------------------------------------------------
self_test() {
  local self dir n_pass=0 n_fail=0 rc out
  self=${BASH_SOURCE[0]}
  dir=$(mktemp -d "${TMPDIR:-/tmp}/lv-compose-pull-selftest.XXXXXX") || return 2
  # shellcheck disable=SC2317  # the stub is generated and run by the cases below
  cat >"$dir/docker" <<'STUB'
#!/usr/bin/env bash
d=${LV_STUB_DIR:?stub docker: LV_STUB_DIR unset}
case "$1 $2" in
  "compose config")                      # docker compose config --images <service>...
    shift 3
    for s in "$@"; do
      [ -f "$d/image.$s" ] || { echo "no such service: $s" >&2; exit 15; }
      cat "$d/image.$s"
    done
    exit 0 ;;
  "compose pull")                        # docker compose pull [--quiet] <service>...
    n=0; [ -f "$d/pulls" ] && n=$(cat "$d/pulls")
    n=$((n + 1)); printf '%s\n' "$n" >"$d/pulls"
    if [ -f "$d/pull.fail.$n" ]; then
      echo "Error response from daemon: Get \"https://$(cat "$d/registry")/v2/shopify/toxiproxy/manifests/sha256:deadbeef\": EOF" >&2
      exit 1
    fi
    # what a real pull does with the image: it lands in the local store
    for a in "$@"; do
      case "$a" in -*|compose|pull) continue ;; esac
      i=$(cat "$d/image.$a")
      grep -qxF "$i" "$d/have" 2>/dev/null || printf '%s\n' "$i" >>"$d/have"
    done
    exit 0 ;;
  "image inspect")                       # docker image inspect <image>
    [ -f "$d/have" ] && grep -qxF "$3" "$d/have" && exit 0
    exit 1 ;;
esac
echo "stub docker: unexpected call: $*" >&2
exit 64
STUB
  chmod +x "$dir/docker"
  # The registry probe seam: answers "down" while $dir/probe.down exists, so the bounded wait is
  # exercised without a network.
  cat >"$dir/probe" <<'PROBE'
#!/usr/bin/env bash
d=${LV_STUB_DIR:?stub probe: LV_STUB_DIR unset}
[ -f "$d/probe.down" ] && exit 1
exit 0
PROBE
  chmod +x "$dir/probe"
  img=ghcr.io/shopify/toxiproxy:2.13.0
  printf '%s\n' "$img" >"$dir/image.toxiproxy"
  printf 'ghcr.io\n' >"$dir/registry"

  reset() { rm -f "$dir"/pulls "$dir"/pull.fail.* "$dir"/probe.down; : >"$dir/have"; }
  run_case() { # <name> <expected rc> <setup fn>
    local name=$1 want=$2 setup=$3
    reset
    $setup
    out=$(GITHUB_ACTIONS='' LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" LV_COMPOSE_REGISTRY_PROBE="$dir/probe" \
          LV_COMPOSE_PULL_TIMEOUT=10 LV_COMPOSE_REGISTRY_WAIT=2 LV_COMPOSE_PROBE_POLL=1 \
          bash "$self" toxiproxy 2>&1); rc=$?
    if [ "$rc" = "$want" ]; then
      n_pass=$((n_pass + 1)); echo "ok   $name (rc $rc)"
    else
      n_fail=$((n_fail + 1)); echo "FAIL $name: rc $rc, want $want"
      sed 's/^/     | /' <<<"$out"
    fi
    LAST_OUT=$out
    LAST_PULLS=$([ -f "$dir/pulls" ] && cat "$dir/pulls" || echo 0)
  }
  # The scenario setups: what the stub does for each pull attempt, and what is in the store.
  s_first_ok()  { :; }                                              # no failing attempt
  s_second_ok() { : >"$dir/pull.fail.1"; }                           # the retry is what delivers it
  s_gone()      { : >"$dir/pull.fail.1"; : >"$dir/pull.fail.2"; : >"$dir/probe.down"; }
  s_cached()    { : >"$dir/pull.fail.1"; : >"$dir/pull.fail.2"; printf '%s\n' "$img" >>"$dir/have"; }

  run_case "first pull ok"                    0 s_first_ok
  [ "$LAST_PULLS" = 1 ] || { echo "FAIL first pull ok: it pulled $LAST_PULLS times, want 1 (no retry when nothing failed)"; n_fail=$((n_fail + 1)); }
  run_case "EOF, one retry pulls it"          0 s_second_ok
  [ "$LAST_PULLS" = 2 ] || { echo "FAIL retry: it pulled $LAST_PULLS times, want 2 (exactly one retry)"; n_fail=$((n_fail + 1)); }
  run_case "registry down for both pulls"     1 s_gone
  [ "$LAST_PULLS" = 2 ] || { echo "FAIL registry down: it pulled $LAST_PULLS times, want 2 (one retry even when the wait expires)"; n_fail=$((n_fail + 1)); }
  case $LAST_OUT in
    *"::error::"*"$img"*) ;;
    *) echo "FAIL both pulls down: the error must name the image ($img)"; n_fail=$((n_fail + 1));;
  esac
  run_case "both pulls failed, image local"   0 s_cached

  local pair got
  for pair in mysql:8.4.13=docker.io percona/percona-server:8.4.11=docker.io "$img=ghcr.io" localhost:5000/x=localhost:5000; do
    got=$(registry_of "${pair%=*}")
    [ "$got" = "${pair##*=}" ] || { echo "FAIL the registry of ${pair%=*}: $got, want ${pair##*=}"; n_fail=$((n_fail + 1)); }
  done

  # A service compose knows no image for is a workflow bug: exit 2, before any pull.
  reset; mv "$dir/image.toxiproxy" "$dir/image.saved"
  out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" bash "$self" toxiproxy 2>&1); rc=$?
  if [ "$rc" = 2 ]; then
    n_pass=$((n_pass + 1)); echo "ok   unknown service (rc 2)"
  else
    n_fail=$((n_fail + 1)); echo "FAIL unknown service: rc $rc, want 2"; sed 's/^/     | /' <<<"$out"
  fi
  mv "$dir/image.saved" "$dir/image.toxiproxy"

  # No service named at all is a usage error (and never a silent success).
  out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" bash "$self" 2>&1); rc=$?
  if [ "$rc" = 2 ]; then
    n_pass=$((n_pass + 1)); echo "ok   no service named (rc 2)"
  else
    n_fail=$((n_fail + 1)); echo "FAIL no service named: rc $rc, want 2"; sed 's/^/     | /' <<<"$out"
  fi

  rm -rf "$dir"
  if [ "$n_fail" = 0 ]; then
    echo "ci-compose-pull --self-test: PASS (${n_pass} cases)"
    return 0
  fi
  echo "ci-compose-pull --self-test: FAIL (${n_fail} of $((n_pass + n_fail)) cases)"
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
for a in "$@"; do
  case "$a" in
    -*) echo "ci-compose-pull: unknown option $a" >&2; usage; exit 2 ;;
    *) services+=("$a") ;;
  esac
done
if [ "${#services[@]}" = 0 ]; then
  echo "::error::ci-compose-pull: no service named (the job must name what it starts)" >&2
  usage
  exit 2
fi

# Resolve the images first (offline), so every later message names the image next to the service.
declare -A image_of=()
for s in "${services[@]}"; do
  img=$(compose config --images "$s" 2>/dev/null | head -1)
  if [ -z "$img" ]; then
    echo "::error::ci-compose-pull: docker compose config knows no image for service '$s' (COMPOSE_FILE=${COMPOSE_FILE:-unset}, COMPOSE_PROFILES=${COMPOSE_PROFILES:-unset}): a workflow bug, not a registry one" >&2
    exit 2
  fi
  image_of[$s]=$img
done

echo "compose pull: ${services[*]}"
for s in "${services[@]}"; do echo "  ${s}: ${image_of[$s]}"; done

# Before the job's first pull and first server: the servers' fixed host ports are theirs alone.
"$(dirname "${BASH_SOURCE[0]}")/ci-reserve-ports.sh" "${services[@]}" || exit 1
"$(dirname "${BASH_SOURCE[0]}")/ci-docker-login.sh"

if ! pull_attempt "${services[@]}"; then
  echo "compose pull: the first attempt failed; waiting at most ${REGISTRY_WAIT}s for the registry to answer again"
  # ONE bounded wait: it leaves as soon as every registry answers, and never past the bound. Each
  # registry is probed once per round (the 15 sources of integration-pg-multi are one docker.io),
  # and the deadline is checked inside the round too, so a probe that burns its own 5 s cannot
  # stretch the bound past one probe plus the poll.
  deadline=$((SECONDS + REGISTRY_WAIT))
  registries=()
  for s in "${services[@]}"; do
    h=$(registry_of "${image_of[$s]}")
    for seen in "${registries[@]:-}"; do [ "$seen" = "$h" ] && continue 2; done
    registries+=("$h")
  done
  echo "  registries: ${registries[*]}"
  while :; do
    waiting=0
    for h in "${registries[@]}"; do
      registry_answers "$h" || { waiting=1; break; }
      [ "$SECONDS" -lt "$deadline" ] || { waiting=1; break; }
    done
    [ "$waiting" = 0 ] && break
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "compose pull: the registry never answered within ${REGISTRY_WAIT}s; trying the pull anyway"
      break
    fi
    sleep "$PROBE_POLL"
  done
  pull_attempt "${services[@]}" || true
fi

# The verdict, independent of the exit codes above: an image in the local store is what
# `docker compose up` can start. Anything missing stops the job here.
missing=0
for s in "${services[@]}"; do
  img=${image_of[$s]}
  if image_present "$img"; then
    echo "  ok ${s}: ${img} is in the local image store"
  else
    echo "::error::service ${s}: image ${img} (registry $(registry_of "$img")) is still not in the local image store after two bounded pulls and a bounded registry wait (#489): the registry did not serve it, so this job must not run tests without ${s}" >&2
    missing=1
  fi
done
exit "$missing"
