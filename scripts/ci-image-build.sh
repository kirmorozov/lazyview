#!/usr/bin/env bash
# Build one linux/<arch> image for ci.yml's e2e job.
# LV_IMAGE_ARCHIVE selects an OCI archive with max provenance and SBOM; without it,
# the original loaded-image mode is retained. Only the exact #376 cache-write
# denial is tolerated, and only when the required image output survives.
#
# usage: scripts/ci-image-build.sh [--self-test] <linux/amd64|linux/arm64> <image:tag>
# Env: REVISION/GITHUB_SHA, LV_IMAGE_BUILD_LOG, LV_IMAGE_ARCHIVE,
# LV_IMAGE_METADATA, LV_IMAGE_PROVENANCE_BUILDER_ID, LV_DOCKER.
# Exit codes: 0 output ready; 1 build failed; 2 usage or invalid metadata.
# --self-test covers the build cases and the ci.yml/publish-image.yml wiring.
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
make_archive() {
  [ -n "${LV_IMAGE_ARCHIVE:-}" ] || return 0
  mkdir -p "$(dirname "$LV_IMAGE_ARCHIVE")" "$d/oci"
  printf '%s\n' '{"schemaVersion":2,"manifests":[{"digest":"sha256:00"}]}' >"$d/oci/index.json"
  tar -cf "$LV_IMAGE_ARCHIVE" -C "$d/oci" index.json
}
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
        make_archive
        exit 0 ;;
      denied|denied-no-image)
        # the real #376 shape: the image imports first (#24 DONE), the cache export dies after
        echo "#22 exporting to docker image format DONE"
        echo "#24 importing to docker DONE"
        [ "$mode" = denied ] && printf '%s\n' "$tag" >>"$d/have"
        [ "$mode" = denied-no-image ] || make_archive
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

  reset() { rm -f "$dir/buildx.args" "$dir/have" "$dir/archive.tar"; rm -rf "$dir/oci"; }
  # run_case <name> <mode> <platform> <want rc> [expect-substring ...]
  run_case() {
    local name=$1 mode=$2 platform=$3 want=$4
    shift 4
    reset
    printf '%s\n' "$mode" >"$dir/mode"
    out=$(LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" REVISION="$rev" \
          LV_IMAGE_BUILD_LOG="$dir/build.log" LV_IMAGE_ARCHIVE="${LV_TEST_ARCHIVE:-}" \
          LV_IMAGE_METADATA="${LV_TEST_METADATA:-}" \
          LV_IMAGE_PROVENANCE_BUILDER_ID="${LV_TEST_PROVENANCE_BUILDER_ID:-}" \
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

  # Default loaded-image and archive cases share the exact denial gate.
  run_case "build ok"                          ok               linux/amd64 0
  run_case "cache write denied, image loaded"  denied           linux/amd64 0 "::warning::" "#376"
  run_case "denied but image never imported"   denied-no-image  linux/amd64 1 "::error::"
  run_case "real build failure"                build-fail       linux/amd64 1 "::error::"
  run_case "failure after load, no denial"     fail-with-image  linux/amd64 1 "::error::"
  run_case "arm64 cache write denied"          denied           linux/arm64 0 "::warning::"
  LV_TEST_ARCHIVE="$dir/archive.tar"
  run_case "archive build ok"                  ok               linux/amd64 0
  run_case "archive cache write denied"        denied           linux/amd64 0 "::warning::" "#376"
  run_case "archive denial without archive"    denied-no-image  linux/amd64 1 "::error::"
  unset LV_TEST_ARCHIVE

  # Check both output modes, metadata flags, and the per-platform cache scopes.
  check_args() { # <name> <platform> <flag>...
    local name=$1 platform=$2
    shift 2
    reset; printf 'ok\n' >"$dir/mode"
    LV_STUB_DIR="$dir" LV_DOCKER="$dir/docker" REVISION="$rev" LV_IMAGE_BUILD_LOG="$dir/build.log" \
      LV_IMAGE_ARCHIVE="${LV_TEST_ARCHIVE:-}" LV_IMAGE_METADATA="${LV_TEST_METADATA:-}" \
      LV_IMAGE_PROVENANCE_BUILDER_ID="${LV_TEST_PROVENANCE_BUILDER_ID:-}" \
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
  LV_TEST_ARCHIVE="$dir/archive.tar"
  LV_TEST_METADATA='{"labels":{"org.opencontainers.image.version":"edge","org.opencontainers.image.created":"2026-12-27T00:00:00Z","org.opencontainers.image.source":"https://github.com/kirmorozov/lazyview"},"annotations":["manifest:test.manifest=yes","index:test.index=yes"]}'
  check_args "archive build call" linux/amd64 \
    --platform linux/amd64 --output "type=oci,dest=$dir/archive.tar" \
    --tag lazyview:ci-selftest --build-arg "REVISION=$rev" \
    --provenance=mode=max --sbom=true \
    --label org.opencontainers.image.version=edge \
    --label org.opencontainers.image.created=2026-12-27T00:00:00Z \
    --label org.opencontainers.image.source=https://github.com/kirmorozov/lazyview \
    --annotation manifest:test.manifest=yes --annotation index:test.index=yes \
    --build-arg VERSION=edge --build-arg CREATED=2026-12-27T00:00:00Z \
    --build-arg SOURCE=https://github.com/kirmorozov/lazyview \
    --cache-from type=gha,scope=image-amd64 \
    --cache-to type=gha,scope=image-amd64,mode=max
  if grep -qxF -- '--load' "$dir/buildx.args"; then
    echo "FAIL archive build call: --load cannot export an attested index"
    n_fail=$((n_fail + 1))
  else
    n_pass=$((n_pass + 1)); echo "ok   archive build call has no --load"
  fi
  unset LV_TEST_ARCHIVE LV_TEST_METADATA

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
      on { print }' "${step_file:-$ci}"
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
    step_file=$ci
    check_wiring "e2e amd64 build uses archive script" "build linux/amd64" \
      'scripts/ci-image-build.sh linux/amd64 "$AMD64_IMAGE"' 'LV_IMAGE_ARCHIVE: image-amd64.tar' 'LV_IMAGE_METADATA:' -build-push-action -'uses:' -continue-on-error
    check_wiring "e2e arm64 build uses archive script" "build linux/arm64" \
      'scripts/ci-image-build.sh linux/arm64 "$ARM64_IMAGE"' 'LV_IMAGE_ARCHIVE: image-arm64.tar' 'LV_IMAGE_METADATA:' -build-push-action -'uses:' -continue-on-error
    check_wiring "amd64 archive is loaded" "load linux/amd64 archive" \
      'skopeo copy --override-arch amd64 oci-archive:image-amd64.tar "docker-daemon:$AMD64_IMAGE"' -'if:'
    check_wiring "arm64 archive is loaded" "load linux/arm64 archive" \
      'skopeo copy --override-arch arm64 oci-archive:image-arm64.tar "docker-daemon:$ARM64_IMAGE"' -'if:'
    check_wiring "amd64 smoke runs unconditionally" "smoke test linux/amd64" \
      'make docker-smoke IMAGE="$AMD64_IMAGE"' -'if:'
    check_wiring "arm64 smoke runs unconditionally" "smoke test linux/arm64 (QEMU)" \
      'make docker-smoke IMAGE="$ARM64_IMAGE"' -'if:'
    check_wiring "image archives are uploaded" "upload image archives" \
      'name: image-archives' 'image-amd64.tar' 'image-arm64.tar' 'if-no-files-found: error'
    check_wiring "scan downloads image archives" "download image archives" \
      'actions/download-artifact@' 'name: image-archives' 'path: image-archives'
    check_wiring "scan identifies the archive" "identify the scanned archive" \
      'tar -xf "$SCAN_ARCHIVE" -C "$SCAN_ROOT"' 'skopeo inspect --raw "oci-archive:$SCAN_ARCHIVE"' 'scan archive digest='
    check_wiring "scan uses the archive input" "scan the image" \
      './trivy image --input "$SCAN_ROOT"' -build-push-action -'cache-from:'
    grep -qF 'cache-to:' "$ci" && { echo "FAIL ci.yml carries a cache-to key again (the unconditional export of #376)"; n_fail=$((n_fail + 1)); } \
      || { n_pass=$((n_pass + 1)); echo "ok   ci.yml has no cache-to key left"; }
    grep -qF 'metadata: ${{ needs.e2e.outputs.metadata }}' "$ci" \
      && { n_pass=$((n_pass + 1)); echo "ok   publish calls receive e2e metadata"; } \
      || { echo "FAIL publish calls lack e2e metadata"; n_fail=$((n_fail + 1)); }
    step_file=$pub
    check_wiring "publish downloads image archives" "download image archives" \
      'actions/download-artifact@' 'name: image-archives' 'path: image-archives'
    check_wiring "publish pushes archived indexes" "push the archived images" \
      'scripts/ci-image-publish.sh push' -build-push-action
    check_wiring "publish assembles the archived indexes" "create and push the multi-arch index" \
      'scripts/ci-image-publish.sh index'
    grep -qF 'copy --all --preserve-digests' "$root/scripts/ci-image-publish.sh" \
      && { n_pass=$((n_pass + 1)); echo "ok   publish script preserves archive digests"; } \
      || { echo "FAIL publish script lost digest-preserving copy"; n_fail=$((n_fail + 1)); }
    grep -qF 'buildx imagetools create' "$root/scripts/ci-image-publish.sh" \
      && { n_pass=$((n_pass + 1)); echo "ok   publish script assembles the index"; } \
      || { echo "FAIL publish script lost imagetools create"; n_fail=$((n_fail + 1)); }
    check_wiring "publish attests the assembled index" "attest build provenance" \
      'subject-digest: ${{ steps.index.outputs.digest }}'
    grep -qF 'METADATA: ${{ inputs.metadata }}' "$pub" \
      && { n_pass=$((n_pass + 1)); echo "ok   publish reads the caller metadata"; } \
      || { echo "FAIL publish lacks the caller metadata input"; n_fail=$((n_fail + 1)); }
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
archive=${LV_IMAGE_ARCHIVE:-}
output=(--load)
attest=(--provenance=false --sbom=false)
if [ -n "$archive" ]; then
  output=(--output "type=oci,dest=$archive")
  if [ -n "${LV_IMAGE_PROVENANCE_BUILDER_ID:-}" ]; then
    attest=(--attest "type=provenance,mode=max,builder-id=$LV_IMAGE_PROVENANCE_BUILDER_ID" --sbom=true)
  else
    attest=(--provenance=mode=max --sbom=true)
  fi
fi
metadata_args=()
if [ -n "${LV_IMAGE_METADATA:-}" ]; then
  if ! labels=$(jq -r '.labels | to_entries[] | "\(.key)=\(.value)"' <<<"$LV_IMAGE_METADATA") ||
     ! annotations=$(jq -r '.annotations[]' <<<"$LV_IMAGE_METADATA") ||
     ! version=$(jq -r '.labels["org.opencontainers.image.version"] // empty' <<<"$LV_IMAGE_METADATA") ||
     ! created=$(jq -r '.labels["org.opencontainers.image.created"] // empty' <<<"$LV_IMAGE_METADATA") ||
     ! source=$(jq -r '.labels["org.opencontainers.image.source"] // empty' <<<"$LV_IMAGE_METADATA"); then
    echo "::error::ci-image-build: LV_IMAGE_METADATA is not metadata-action JSON" >&2
    exit 2
  fi
  if [ -z "$version" ] || [ -z "$created" ] || [ -z "$source" ]; then
    echo "::error::ci-image-build: LV_IMAGE_METADATA lacks version, created, or source" >&2
    exit 2
  fi
  while IFS= read -r label; do
    [ -z "$label" ] || metadata_args+=(--label "$label")
  done <<<"$labels"
  while IFS= read -r annotation; do
    [ -z "$annotation" ] || metadata_args+=(--annotation "$annotation")
  done <<<"$annotations"
  metadata_args+=(--build-arg "VERSION=$version" --build-arg "CREATED=$created" --build-arg "SOURCE=$source")
fi
archive_ok() {
  [ -n "$archive" ] && [ -s "$archive" ] &&
    tar -xOf "$archive" index.json 2>/dev/null |
      jq -e '.schemaVersion == 2 and (.manifests | length > 0)' >/dev/null 2>&1
}

# One buildx build, the log tee'd so the verdict below can match it (and the runner log shows
# it live). pipefail: the build's exit status wins over tee's.
set -o pipefail
if "$DOCKER" buildx build \
    --progress=plain \
    --platform "$platform" \
    "${output[@]}" \
    --tag "$image" \
    --build-arg "REVISION=$revision" \
    "${attest[@]}" \
    "${metadata_args[@]}" \
    "${cache_from[@]}" \
    --cache-to "$cache_to" \
    . 2>&1 | tee "$log"; then
  if [ -z "$archive" ] || archive_ok; then
    exit 0
  fi
  echo "::error::$image: buildx succeeded without a readable OCI archive at $archive" >&2
  exit 1
fi

# Tolerate only the exact #376 cache denial when the required image output survives.
if grep -qF -- "$DENIAL" "$log" 2>/dev/null; then
  if { [ -n "$archive" ] && archive_ok; } ||
     { [ -z "$archive" ] && "$DOCKER" image inspect "$image" >/dev/null 2>&1; }; then
    echo "::warning::$image: the image output survived; only the GitHub Actions cache write failed ($DENIAL -- a run whose pull request was merged or closed before this leg). The image output is what the smoke test and the end-to-end check consume, so the leg passes without the cache (#376)."
    exit 0
  fi
fi
if [ -n "$archive" ]; then
  echo "::error::$image: the $platform build failed and no readable OCI archive survived (the log needs '$DENIAL' AND a valid archive); this is a real build failure and stays red. The build log is above (tee'd to $log)." >&2
else
  echo "::error::$image: the $platform build failed for a reason other than the post-merge cache write (#376): the log needs '$DENIAL' AND the tagged image needs to be in docker -- missing either, this is a real build failure and stays red. The build log is above (tee'd to $log)." >&2
fi
exit 1
