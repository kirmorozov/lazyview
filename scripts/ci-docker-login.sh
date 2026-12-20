#!/usr/bin/env bash
# A job's pulls must not fail on a Docker Hub login the job never made. No workflow logs in there: the
# docker client of the hosted runner comes with a login of its own (`docker info`: "Username:
# githubactions"), and on 2026-12-16 Docker Hub refused it in every job ("unauthorized: incorrect
# username or password", then "toomanyrequests: too many failed login attempts for username or IP
# address").
#
#   scripts/ci-docker-login.sh              one small pull with the client as it is. Is the login
#                                           refused, `docker logout` drops it for the rest of the job:
#                                           compose, buildx and builds then pull without one. Any other
#                                           answer changes nothing
#   scripts/ci-docker-login.sh --self-test  run by lint
#
# scripts/ci-compose-pull.sh calls it before its first pull; a job that uses docker/setup-*-action
# runs it as a step before that. It never fails a job: the pulls after it do that, with their own
# retries. Does nothing outside GitHub Actions, where the login is somebody's own.
set -uo pipefail

IMAGE=hello-world
DOCKER=${LV_DOCKER:-docker}   # the --self-test seam

try_pull() { out=$(timeout 60 "$DOCKER" pull --quiet "$IMAGE" 2>&1); }

self_test() {
  local dir log got fails=0
  dir=$(mktemp -d "${TMPDIR:-/tmp}/lv-docker-login.XXXXXX") || return 2
  # The stub answers a pull with $dir/login while the client has a login and with $dir/anonymous
  # after the logout; an empty file is a pull that works.
  cat >"$dir/docker" <<'STUB'
#!/usr/bin/env bash
d=${0%/*}
echo "$1" >>"$d/calls"
case "$1" in
  logout) rm "$d/client" ;;
  pull) if [ -e "$d/client" ]; then f=$d/login; else f=$d/anonymous; fi
        [ ! -s "$f" ] || { cat "$f" >&2; exit 1; } ;;
esac
STUB
  chmod +x "$dir/docker"
  run() { # <name> <GITHUB_ACTIONS> <answer with the login> <answer without> <the docker calls> <text of the log>
    : >"$dir/client"; : >"$dir/calls"
    printf '%s' "$3" >"$dir/login"; printf '%s' "$4" >"$dir/anonymous"
    log=$(GITHUB_ACTIONS=$2 LV_DOCKER="$dir/docker" bash "${BASH_SOURCE[0]}" 2>&1) || log="exit $?: $log"
    got=$(paste -sd' ' "$dir/calls")
    case "$got|$log" in
      "$5|"*"$6"*) echo "ok   $1" ;;
      *) fails=$((fails + 1)); echo "FAIL $1: docker calls '$got' (want '$5'), the log must hold '$6': $log" ;;
    esac
  }
  # Both texts as Docker Hub sent them on 2026-12-16.
  local head='Error response from daemon: Head "https://registry-1.docker.io/v2/library/mysql/manifests/8.4.13"'
  local wrong="$head: unauthorized: incorrect username or password"
  local locked="$head: toomanyrequests: too many failed login attempts for username or IP address"
  run "login accepted"          true "" "" "pull" "pulls work with the docker client as it is"
  run "login refused"           true "$wrong" "" "pull logout pull" "pulls work without it"
  run "login locked out"        true "$locked" "" "pull logout pull" "pulls work without it"
  run "refused both ways"       true "$wrong" "$locked" "pull logout pull" "::warning::"
  run "no answer"               true "$head: EOF" "" "pull" "EOF"
  run "pull limit reached"      true "$head: toomanyrequests: You have reached your pull rate limit" "" "pull" "pull rate limit"
  run "outside GitHub Actions"  ""   "$wrong" "" "" ""
  rm -rf "$dir"
  [ "$fails" = 0 ] || { echo "ci-docker-login --self-test: FAIL ($fails)"; return 1; }
  echo "ci-docker-login --self-test: PASS"
}

[ "${1:-}" != --self-test ] || { self_test; exit $?; }
[ "${GITHUB_ACTIONS:-}" = true ] || exit 0

if try_pull; then
  echo "ci-docker-login: pulls work with the docker client as it is"
elif grep -qE 'unauthorized|too many failed login attempts' <<<"$out"; then
  echo "ci-docker-login: Docker Hub refused the runner's login: $out"
  "$DOCKER" logout
  if try_pull; then
    echo "ci-docker-login: logged out, pulls work without it"
  else
    echo "::warning::ci-docker-login: logged out, and Docker Hub refuses a pull without a login too: $out"
  fi
else
  echo "ci-docker-login: the test pull failed, and not on the login; nothing changed: $out"
fi
exit 0
