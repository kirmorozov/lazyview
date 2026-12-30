#!/usr/bin/env bash
# Publish the OCI archives produced by ci.yml's e2e job.
set -euo pipefail
SKOPEO=${LV_SKOPEO:-skopeo}
DOCKER=${LV_DOCKER:-docker}

login() {
  : "${GH_TOKEN:?}" "${GITHUB_ACTOR:?}" "${RUNNER_TEMP:?}"
  local authfile="${RUNNER_TEMP}/skopeo-auth.json"
  mkdir -p "$(dirname "$authfile")"
  printf '%s' "$GH_TOKEN" | "$SKOPEO" login ghcr.io --username "$GITHUB_ACTOR" --password-stdin --authfile "$authfile"
}

push() {
  : "${IMAGE:?}" "${RUNNER_TEMP:?}"
  local authfile="${RUNNER_TEMP}/skopeo-auth.json"
  local arch archive raw digest
  : > archived-digests.tsv
  for arch in amd64 arm64; do
    archive="image-archives/image-$arch.tar"
    [ -f "$archive" ] || { echo "::error::missing $archive" >&2; return 1; }
    raw="$arch.index.json"
    "$SKOPEO" inspect --raw "oci-archive:$archive" > "$raw"
    digest="sha256:$(sha256sum "$raw" | cut -d' ' -f1)"
    echo "$arch $digest" >> archived-digests.tsv
    "$SKOPEO" copy --all --preserve-digests --dest-authfile "$authfile" "oci-archive:$archive" "docker://$IMAGE@$digest"
    "$DOCKER" buildx imagetools inspect --raw "$IMAGE@$digest" > "$arch.pushed.json"
    cmp "$raw" "$arch.pushed.json"
  done
}

index() {
  : "${IMAGE:?}" "${METADATA:?}" "${GITHUB_OUTPUT:?}"
  jq -e '(.tags | length > 0) and (.annotations | type == "array")' <<<"$METADATA" >/dev/null
  local args=() sources=() tag annotation arch digest first_tag
  while IFS= read -r tag; do
    [ -z "$tag" ] || args+=(--tag "$tag")
  done < <(jq -r '.tags[]' <<<"$METADATA")
  while IFS= read -r annotation; do
    case "$annotation" in
      index:*|manifest-descriptor:*) args+=(--annotation "$annotation") ;;
    esac
  done < <(jq -r '.annotations[]' <<<"$METADATA")
  while read -r arch digest; do
    [ -z "$arch" ] || sources+=("$IMAGE@$digest")
  done < archived-digests.tsv
  [ "${#sources[@]}" -eq 2 ]
  "$DOCKER" buildx imagetools create "${args[@]}" "${sources[@]}"
  first_tag=$(jq -r '.tags[0]' <<<"$METADATA")
  digest=$("$DOCKER" buildx imagetools inspect "$first_tag" --format '{{json .Manifest.Digest}}' | jq -r .)
  {
    echo "digest=$digest"
    echo "tags<<LV_TAGS"
    jq -r '.tags[]' <<<"$METADATA"
    echo "LV_TAGS"
  } >> "$GITHUB_OUTPUT"
}

self_test() {
  local dir n_fail=0
  dir=$(mktemp -d "${TMPDIR:-/tmp}/lv-image-publish-selftest.XXXXXX") || return 2
  cat >"$dir/skopeo" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
d=${LV_STUB_DIR:?}
printf '%s\n' "$*" >>"$d/skopeo.calls"
case "$1" in
  login) cat >/dev/null ;;
  inspect)
    archive=${@: -1}
    arch=$(basename "${archive#oci-archive:}" .tar)
    cat "$d/raw-$arch.json" ;;
  copy)
    archive= dest=
    for a in "$@"; do
      case "$a" in
        oci-archive:*) archive=$a ;;
        docker://*) dest=$a ;;
      esac
    done
    arch=$(basename "${archive#oci-archive:}" .tar)
    digest=${dest##*@}
    cp "$d/raw-$arch.json" "$d/pushed-$digest.json" ;;
  *) exit 64 ;;
esac
STUB
  cat >"$dir/docker" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
d=${LV_STUB_DIR:?}
printf '%s\n' "$*" >>"$d/docker.calls"
[ "$1 $2" = 'buildx imagetools' ] || exit 64
shift 2
case "$1" in
  inspect)
    if [ "${2:-}" = --raw ]; then
      ref=${@: -1}
      digest=${ref##*@}
      cat "$d/pushed-$digest.json"
    else
      printf '%s\n' '"sha256:index-digest"'
    fi ;;
  create) ;;
  *) exit 64 ;;
esac
STUB
  chmod +x "$dir/skopeo" "$dir/docker"
  mkdir -p "$dir/image-archives" "$dir/runner"
  : >"$dir/image-archives/image-amd64.tar"
  : >"$dir/image-archives/image-arm64.tar"
  printf '%s\n' '{"schemaVersion":2,"manifests":[]}' >"$dir/raw-image-amd64.json"
  printf '%s\n' '{"schemaVersion":2,"manifests":[]}' >"$dir/raw-image-arm64.json"
  : >"$dir/github-output"
  if (
    cd "$dir"
    export LV_STUB_DIR="$dir"
    SKOPEO="$dir/skopeo"; DOCKER="$dir/docker"
    export IMAGE=ghcr.io/example/lazyview RUNNER_TEMP="$dir/runner"
    export GITHUB_ACTOR=actor GH_TOKEN=token GITHUB_OUTPUT="$dir/github-output"
    export METADATA='{"tags":["ghcr.io/example/lazyview:edge"],"annotations":["manifest:test.manifest=yes","index:test.index=yes"]}'
    login && push && index
  ); then
    :
  else
    n_fail=1
  fi
  for expected in \
    '--all --preserve-digests' \
    'docker://ghcr.io/example/lazyview@sha256:' \
    'imagetools create' \
    '--annotation index:test.index=yes'; do
    if ! grep -qF -- "$expected" "$dir/skopeo.calls" "$dir/docker.calls"; then
      echo "FAIL missing $expected"
      n_fail=1
    fi
  done
  for expected in 'digest=sha256:index-digest' 'ghcr.io/example/lazyview:edge'; do
    grep -qF -- "$expected" "$dir/github-output" || { echo "FAIL output lacks $expected"; n_fail=1; }
  done
  rm -rf "$dir"
  if [ "$n_fail" = 0 ]; then
    echo "ci-image-publish --self-test: PASS"
    return 0
  fi
  echo "ci-image-publish --self-test: FAIL"
  return 1
}

case "${1:-}" in
  --self-test) self_test ;;
  login) login ;;
  push) push ;;
  index) index ;;
  *) echo "usage: scripts/ci-image-publish.sh [--self-test|login|push|index]" >&2; exit 2 ;;
esac
