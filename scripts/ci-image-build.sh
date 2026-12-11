#!/usr/bin/env bash
# #376: build ONE linux/<arch> image of the Dockerfile for the `image smoke + end-to-end`
# (e2e) job of ci.yml, and let the step pass when the ONLY failure was the GitHub Actions
# cache write on a run that outlived its pull request.
#
# The defect this exists for (issue #376; runs 45582567735 of #371 and 45548822450 of #364,
# both on 2026-11-25): the two e2e build steps exported their per-platform build cache
# unconditionally (`cache-to: type=gha,scope=image-<arch>,mode=max`). A pull_request run
# whose PR is merged (and its head branch deleted) while this leg is still queued or
# running gets a token with NO writable cache scopes, and buildx then dies in
# `#25 exporting to GitHub Actions Cache` with
#     ERROR: failed to reserve cache: cache write denied: token has no writable scopes
# AFTER the image was already built and imported into docker (`#24 importing to docker
# DONE`) -- so the job died on a cache write before its smoke test ever ran, red against a
# head that had been green before the merge. A plain `continue-on-error` on the build step
# would also swallow real build breaks, so the tolerance is an exact error-string match
# PLUS the proof that the image is really loaded, and everything else stays red.
#
#   scripts/ci-image-build.sh [--self-test] <linux/amd64|linux/arm64> <image:tag>
#
# What it does, in order:
#   1. `docker buildx build --platform <p> --load --tag <image> --build-arg REVISION=<rev>
#      --provenance=false --sbom=false <cache flags> .`, tee'd to a log file
#      (LV_IMAGE_BUILD_LOG, default build-<arch>.log) -- the same build docker/build-push-action
#      ran here before (it is why the log exists at all: the action gave the job no log to
#      match), with the SAME per-platform gha cache scopes the publish job builds from:
#      amd64 restores image-amd64, arm64 restores image-amd64 + image-arm64 (warm cross-arch
#     layers), and each exports its own scope with mode=max. publish-image.yml still only
#      assembles from these caches, and scan-image still rebuilds as a cache hit;
#   2. exit 0 while the build passed;
#   3. when it failed: tolerate it -- and ONLY it -- when the log holds buildx's exact
#      cache-export denial (DENIAL below) AND `docker image inspect` finds the tagged image.
#      Both facts together prove the image was built and imported and the cache write was
#      the thing that failed. A denial without a loaded image (the import itself broke) or a
#      failure with an image but no denial is exit 1: the carve-out never widens.
#
# Exit codes:
#   0  the image is built and loaded in docker (possibly without the cache write);
#   1  the build failed for any other reason (real build red stays red);
#   2  usage -- unknown platform, no image, no revision (a workflow bug, not a build one).
#
# Env (CI provides the first two):
#   REVISION            the commit the image records (default $GITHUB_SHA)
#   GITHUB_SHA          fallback for REVISION
#   LV_IMAGE_BUILD_LOG  where the tee'd build log goes (default build-<arch>.log)
#   LV_DOCKER           the docker binary (default "docker"; the --self-test seam)
#
# Run by the two build steps of ci.yml's e2e job. `scripts/ci-image-build.sh --self-test`
# (run by `lint`) drives every case above through a stubbed docker -- no buildx, no daemon,
# no cache service -- and checks the wiring in ci.yml and publish-image.yml the fix depends
# on: the e2e job must keep calling this script, its build steps must not grow back an
# unconditional cache-to or a continue-on-error, the smoke steps must stay unconditional
# (exit 0 here is what lets them run), and the two cache scopes must still be the ones
# publish-image.yml restores. So this gate cannot regress to #376 silently.
set -uo pipefail

# The exact buildx export failure of #376 (matched as a fixed string, never a pattern).
DENIAL='cache write denied: token has no writable scopes'
DOCKER=${LV_DOCKER:-docker}

usage() {
  echo "usage: scripts/ci-image-build.sh [--self-test] <linux/amd64|linux/arm64> <image:tag>" >&2
  echo "       (the header of this script documents the env and the exit codes)" >&2
}

# ---------------------------------------------------------------------------------------------
# --self-test: the cases this script decides on, through a generated stub docker (same shape as
# scripts/ci-compose-pull.sh --self-test), plus the workflow wiring the fix depends on. The
# stub reads LV_STUB_DIR:
#   mode                 ok | denied | denied-no-image | build-fail | fail-with-image
#   have                 the image refs `docker image inspect` finds in the local store
#   buildx.args          every argument of every `docker buildx build` call, one per line
# ---------------------------------------------------------------------------------------------
self_test() {
  local self dir n_pass=0 n_fail=0 rc out rev
  self=${BASH_SOURCE[0]}
  dir=$(mktemp -d "${TMPDIR:-/tmp}/lv-image-build-selftest.XXXXXX") || return 2
  # shellcheck disable=SC2317  # the stub is generated and run by the cases below
  cat >"$dir/docker" <<'STUB'
#!/usr/bin/env bash
d=${LV_STUB_DIR:?stub docker: LV_STUB_DIR unset}
case "$1" in
  buildx)                        # docker buildx build ...
    [ "$2" = build ] || { echo "stub docker: unexpected buildx subcommand: $2" >&2; exit 64; }
    shift 2
    for a in "$@"; do printf '%s\n' "$a" >>"$d/buildx.args"; done
    tag=; mode=$(cat "$d/mode")
    prev=
    for a in "$@"; do
      [ "$prev" = --tag ] && tag=$a
      prev=$a
    done
    case $mode in
      ok)
        echo "#12 [builder 3/4] RUN cargo build --release"
        echo "#22 exporting to docker image format DONE"
        echo "#24 importing to docker DONE"
        printf '%s\n' "$tag" >>"$d/have"
        exit 0 ;;
      denied|denied-no-image)
        # the real #376 shape: the image imports first (#24 DONE), the cache export dies after
        echo "#22 exporting to docker image format DONE"
        echo "#24 importing to docker DONE"
        [ "$mode" = denied ] && printf '%s\n' "$tag" >>"$d/have"
        echo "#25 exporting to GitHub Actions Cache"
        echo "#25 ERROR: failed to reserve cache: cache write denied: token has no writable scopes" >&2
        echo "ERROR: failed to build: failed to solve: failed to reserve cache: cache write denied: token has no writable scopes" >&2
        exit 1 ;;
      build-fail)
        echo "#12 [builder 3/4] RUN cargo build --release" >&2
        echo "#12 12.3 error[E0308]: mismatched types" >&2
        echo '#12 ERROR: process "/bin/sh -c cargo build --release" did not complete successfully: exit code: 101' >&2
        echo 'ERROR: failed to build: failed to solve: process "/bin/sh -c cargo build --release" did not complete successfully: exit code: 101' >&2
        exit 1 ;;
      fail-with-image)
        # a failure AFTER the load with no denial in the log: a real export break, not #376 --
        # the exact case a continue-on-error on the step would have swallowed
        echo "#24 importing to docker DONE"
        printf '%s\n' "$tag" >>"$d/have"
        echo "#25 exporting to GitHub Actions Cache" >&2
        echo "#25 ERROR: failed to reserve cache: cache service returned 500 Internal Server Error" >&2
        echo "ERROR: failed to build: failed to solve: failed to reserve cache: cache service returned 500 Internal Server Error" >&2
        exit 1 ;;
      *) echo "stub docker: unknown mode: $mode" >&2; exit 64 ;;
    esac ;;
  image)                         # docker image inspect <image>
    [ "$2" = inspect ] || { echo "stub docker: unexpected image subcommand: $2" >&2; exit 64; }
    [ -f "$d/have" ] && grep -qxF "$3" "$d/have" && exit 0
    exit 1 ;;
esac
echo "stub docker: unexpected call: $*" >&2
exit 64
STUB
  chmod +x "$dir/docker"
  rev=1111111111111111111111111111111111111111

  reset() { rm -f "$dir/buildx.args" "$dir/have"; }
  # run_case <name> <mode> <platform> <want rc> [expect-substring ...]
  run_case() {
    local name=$1 mode=$2 platform=$3 want=$4
    shift 4
    reset
    printf '%s\n' "$mode" >"$dir/mode"
    out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" REVISION="$rev" \
          LV_IMAGE_BUILD_LOG="$dir/build.log" \
          bash "$self" "$platform" lazyview:ci-selftest 2>&1); rc=$?
    if [ "$rc" != "$want" ]; then
      n_fail=$((n_fail + 1)); echo "FAIL $name: rc $rc, want $want"
      sed 's/^/     | /' <<<"$out"
      return
    fi
    local s
    for s in "$@"; do
      case $out in
        *"$s"*) ;;
        *) n_fail=$((n_fail + 1)); echo "FAIL $name: output lacks '$s'"
           sed 's/^/     | /' <<<"$out"; return ;;
      esac
    done
    n_pass=$((n_pass + 1)); echo "ok   $name (rc $rc)"
  }

  # The decisions: only the cache-write denial on an already-loaded image passes.
  run_case "build ok"                          ok               linux/amd64 0
  run_case "cache write denied, image loaded"  denied           linux/amd64 0 "::warning::" "#376"
  run_case "denied but image never imported"   denied-no-image  linux/amd64 1 "::error::"
  run_case "real build failure"                build-fail       linux/amd64 1 "::error::"
  run_case "failure after load, no denial"     fail-with-image  linux/amd64 1 "::error::"
  run_case "arm64 cache write denied"          denied           linux/arm64 0 "::warning::"

  # The buildx call keeps everything the action did: the platform, the load, the tag, the
  # revision, no provenance/SBOM, and the same per-platform cache scopes and mode=max export.
  check_args() { # <name> <platform> <flag>...
    local name=$1 platform=$2
    shift 2
    reset; printf 'ok\n' >"$dir/mode"
    LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" REVISION="$rev" LV_IMAGE_BUILD_LOG="$dir/build.log" \
      bash "$self" "$platform" lazyview:ci-selftest >/dev/null 2>&1
    local a missing=0
    for a in "$@"; do
      grep -qxF -- "$a" "$dir/buildx.args" 2>/dev/null || { echo "FAIL $name: buildx call lost '$a'"; missing=1; }
    done
    if [ "$missing" = 0 ]; then n_pass=$((n_pass + 1)); echo "ok   $name"
    else n_fail=$((n_fail + 1)); fi
  }
  # (the stub records one argument per line, so a flag and its value are checked as a pair)
  check_args "amd64 build call" linux/amd64 \
    --platform linux/amd64 --load --tag lazyview:ci-selftest --build-arg "REVISION=$rev" \
    --provenance=false --sbom=false \
    --cache-from type=gha,scope=image-amd64 \
    --cache-to type=gha,scope=image-amd64,mode=max
  check_args "arm64 build call" linux/arm64 \
    --platform linux/arm64 --load --tag lazyview:ci-selftest --build-arg "REVISION=$rev" \
    --provenance=false --sbom=false \
    --cache-from type=gha,scope=image-amd64 \
    --cache-from type=gha,scope=image-arm64 \
    --cache-to type=gha,scope=image-arm64,mode=max

  # Usage errors are exit 2 (a workflow bug fails loudly, before any build).
  for bad in "linux/riscv64 img" "linux/amd64"; do
    reset; printf 'ok\n' >"$dir/mode"
    out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" REVISION="$rev" bash "$self" $bad 2>&1); rc=$?
    if [ "$rc" = 2 ]; then n_pass=$((n_pass + 1)); echo "ok   usage rejected: [$bad] (rc 2)"
    else n_fail=$((n_fail + 1)); echo "FAIL usage rejected: [$bad]: rc $rc, want 2"; sed 's/^/     | /' <<<"$out"; fi
  done

  # ---- the workflow wiring (the #374 lesson: a carve-out nobody checks rots). ----
  local root ci pub
  root=$(cd "$(dirname "$self")/.." && pwd)
  ci=${LV_IMAGE_BUILD_CI_YML:-$root/.github/workflows/ci.yml}
  pub=${LV_IMAGE_BUILD_PUBLISH_YML:-$root/.github/workflows/publish-image.yml}
  [ -f "$ci" ]  || { echo "FAIL workflow files unreadable: $ci"; n_fail=$((n_fail + 1)); }
  [ -f "$pub" ] || { echo "FAIL workflow files unreadable: $pub"; n_fail=$((n_fail + 1)); }

  # step_block <name>: the step's lines, from `      - name: <name>` to the next step or dedent.
  step_block() {
    awk -v t="      - name: $1" '
      $0 == t { on = 1; print; next }
      on && (/^      (- |#)/ || /^    [^ ]/ || /^  [^ ]/) { exit }
      on { print }' "$ci"
  }
  check_wiring() { # <name> <block-name> <must-have>...   (a '-' prefix: must-NOT-have)
    local name=$1 block; block=$(step_block "$2"); shift 2
    local m missing=0
    for m in "$@"; do
      case $m in
        -*) case $block in *"${m#-}"*) echo "FAIL $name: step must not contain '${m#-}'"; missing=1 ;; esac ;;
        *)  case $block in *"$m"*) ;; *) echo "FAIL $name: step lacks '$m'"; missing=1 ;; esac ;;
      esac
    done
    if [ "$missing" = 0 ]; then n_pass=$((n_pass + 1)); echo "ok   $name"
    else n_fail=$((n_fail + 1)); fi
  }
  if [ -f "$ci" ] && [ -f "$pub" ]; then
    # The build steps call this script and are NOT an action step with a tolerant outcome:
    # the only tolerance is the exact one inside this script (#376).
    check_wiring "e2e amd64 build uses the script" "build linux/amd64" \
      'scripts/ci-image-build.sh linux/amd64 "$AMD64_IMAGE"' -build-push-action -'uses:' -continue-on-error
    check_wiring "e2e arm64 build uses the script" "build linux/arm64" \
      'scripts/ci-image-build.sh linux/arm64 "$ARM64_IMAGE"' -build-push-action -'uses:' -continue-on-error
    # The smoke steps are unconditional and sit after the build: exit 0 here is exactly what
    # lets them run -- the triage proof ("the smoke step actually executed").
    check_wiring "amd64 smoke runs unconditionally" "smoke test linux/amd64" \
      'make docker-smoke IMAGE="$AMD64_IMAGE"' -'if:'
    check_wiring "arm64 smoke runs unconditionally" "smoke test linux/arm64 (QEMU)" \
      'make docker-smoke IMAGE="$ARM64_IMAGE"' -'if:'
    # No unconditional cache write ever comes back into the workflow (that was #376), and the
    # readers keep their scopes: scan-image's warm-hit restore, and the scopes publish-image.yml
    # assembles from ("the publish job ... only assembles and pushes" -- the #376 dependency note).
    grep -qF 'cache-to:' "$ci" && { echo "FAIL ci.yml carries a cache-to key again (the unconditional export of #376)"; n_fail=$((n_fail + 1)); } \
      || { n_pass=$((n_pass + 1)); echo "ok   ci.yml has no cache-to key left"; }
    grep -qF 'cache-from: type=gha,scope=image-amd64' "$ci" \
      && { n_pass=$((n_pass + 1)); echo "ok   scan-image keeps its cache-from"; } \
      || { echo "FAIL scan-image lost cache-from: type=gha,scope=image-amd64"; n_fail=$((n_fail + 1)); }
    local scope
    for scope in image-amd64 image-arm64; do
      grep -qF "type=gha,scope=$scope" "$pub" \
        && { n_pass=$((n_pass + 1)); echo "ok   publish-image.yml still restores $scope"; } \
        || { echo "FAIL publish-image.yml no longer restores $scope: it would stop assembling from this build's cache"; n_fail=$((n_fail + 1)); }
    done
    # The script still matches the exact #376 string (a paraphrased match silently matches
    # nothing and the leg goes back to red -- #374's drift class, checked from the inside).
    grep -qF -- "$DENIAL" "$self" \
      && { n_pass=$((n_pass + 1)); echo "ok   the denial literal is still '$DENIAL'"; } \
      || { echo "FAIL the DENIAL literal drifted from the buildx export error"; n_fail=$((n_fail + 1)); }
  fi

  rm -rf "$dir"
  if [ "$n_fail" = 0 ]; then
    echo "ci-image-build --self-test: PASS (${n_pass} cases)"
    return 0
  fi
  echo "ci-image-build --self-test: FAIL (${n_fail} of $((n_pass + n_fail)) cases)"
  return 1
}

# ---------------------------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------------------------
if [ "${1:-}" = --self-test ]; then
  self_test
  exit $?
fi

if [ "$#" != 2 ]; then usage; exit 2; fi
platform=$1
image=$2
case $platform in
  linux/amd64)
    cache_from=(--cache-from type=gha,scope=image-amd64)
    cache_to=type=gha,scope=image-amd64,mode=max
    ;;
  linux/arm64)
    # image-amd64 first: the arm64 leg reuses the warm cross-arch layers of the amd64 build
    # (the same two-source cache-from the action step had).
    cache_from=(--cache-from type=gha,scope=image-amd64 --cache-from type=gha,scope=image-arm64)
    cache_to=type=gha,scope=image-arm64,mode=max
    ;;
  *)
    echo "::error::ci-image-build: unknown platform '$platform' (linux/amd64 or linux/arm64)" >&2
    usage
    exit 2
    ;;
esac
if [ -z "$image" ]; then
  echo "::error::ci-image-build: no image:tag named" >&2
  usage
  exit 2
fi
revision=${REVISION:-${GITHUB_SHA:-}}
if [ -z "$revision" ]; then
  echo "::error::ci-image-build: no REVISION (and no GITHUB_SHA) -- the image must record its commit" >&2
  exit 2
fi

arch=${platform#linux/}
log=${LV_IMAGE_BUILD_LOG:-build-$arch.log}

# One buildx build, the log tee'd so the verdict below can match it (and the runner log shows
# it live). pipefail: the build's exit status wins over tee's.
set -o pipefail
if "$DOCKER" buildx build \
    --progress=plain \
    --platform "$platform" \
    --load \
    --tag "$image" \
    --build-arg "REVISION=$revision" \
    --provenance=false \
    --sbom=false \
    "${cache_from[@]}" \
    --cache-to "$cache_to" \
    . 2>&1 | tee "$log"; then
  exit 0
fi

# The build failed. #376: a run whose pull request was merged or closed while this leg was
# queued gets a token with no writable cache scopes; that export failure happens after
# buildx imported the image, and the loaded image is all this job consumes (the smoke test
# and the end-to-end run `docker run` it). Pass ONLY that one failure: the exact denial in
# the log AND the tagged image in the daemon. A denial whose import never completed, or a
# completed import with any other failure, is a red the run has to explain (#376: a silent
# rerun or a wide continue-on-error is the wrong reflex).
if grep -qF -- "$DENIAL" "$log" 2>/dev/null && "$DOCKER" image inspect "$image" >/dev/null 2>&1; then
  echo "::warning::$image: the image was built and loaded into docker; only the GitHub Actions cache write failed ($DENIAL -- a run whose pull request was merged or closed before this leg). The loaded image is what the smoke test and the end-to-end check consume, so the leg passes without the cache (#376)."
  exit 0
fi
echo "::error::$image: the $platform build failed for a reason other than the post-merge cache write (#376): the log needs '$DENIAL' AND the tagged image needs to be in docker -- missing either, this is a real build failure and stays red. The build log is above (tee'd to $log)." >&2
exit 1
