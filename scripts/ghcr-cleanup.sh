#!/usr/bin/env bash
# shellcheck disable=SC2016 # jq programs intentionally use $ variables
# Delete the two kinds of GHCR package versions retained by ghcr-cleanup.yml.
# All registry reads are made by buildx; all package writes go through gh api.
# Set GHCR_CLEANUP_TMP to a writable directory for a local run (RUNNER_TEMP is
# used on the hosted runner). DRY_RUN defaults to true outside the workflow.
set -euo pipefail

prog=${0##*/}
die() { printf '%s: %s\n' "$prog" "$*" >&2; exit 1; }
usage() {
  cat <<EOF
usage: $prog [--rule untagged|sha|all] [--dry-run true|false] [--plan FILE]
Environment: GITHUB_REPOSITORY_OWNER (or OWNER), PACKAGE_NAME, REGISTRY,
OLDER_THAN, SHA_OLDER_THAN, VERSIONS_API, DELETE_API, GH, DOCKER.
EOF
}

rule=${CLEANUP_RULE:-all}
dry_run=${DRY_RUN:-true}
plan_file=
owner=${GITHUB_REPOSITORY_OWNER:-${OWNER:-}}
package=${PACKAGE_NAME:-lazyview}
registry=${REGISTRY:-ghcr.io}
older_than=${OLDER_THAN:-1 hour}
sha_older_than=${SHA_OLDER_THAN:-90 days}
versions_api=${VERSIONS_API:-}
delete_api=${DELETE_API:-}
while (($#)); do
  case $1 in
    --rule)
      (($# >= 2)) || die '--rule needs a value'
      rule=$2; shift 2 ;;
    --dry-run)
      (($# >= 2)) || die '--dry-run needs a value'
      dry_run=$2; shift 2 ;;
    --plan)
      (($# >= 2)) || die '--plan needs a value'
      plan_file=$2; shift 2 ;;
    --owner)
      (($# >= 2)) || die '--owner needs a value'
      owner=$2; shift 2 ;;
    --package)
      (($# >= 2)) || die '--package needs a value'
      package=$2; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ $rule == sha-tags ]] && rule=sha
[[ $rule == untagged || $rule == sha || $rule == all ]] || die "unknown rule: $rule"
[[ $dry_run == true || $dry_run == false ]] || die 'dry-run must be true or false'
[[ $owner =~ ^[A-Za-z0-9_.-]+$ ]] || die 'owner is missing or invalid'
[[ $package =~ ^[A-Za-z0-9_.-]+$ ]] || die 'package is missing or invalid'
versions_api=${versions_api:-/users/$owner/packages/container/$package/versions}
delete_api=${delete_api:-/users/$owner/packages/container/$package/versions}
image=$registry/$owner/$package
GH=${GH:-gh}
DOCKER=${DOCKER:-docker}
JQ=${JQ:-jq}
for command in "$GH" "$DOCKER" "$JQ"; do
  command -v "$command" >/dev/null 2>&1 || die "required command not found: $command"
done

# GNU date understands the same human intervals accepted by the old action.
cutoff() {
  local value=$1
  [[ $value =~ ^[0-9]+[[:space:]]+(second|minute|hour|day|week|month|year)s?$ ]] \
    || die "invalid age interval: $value"
  date -u -d "$value ago" +%s || die "cannot parse age interval: $value"
}
untagged_cutoff=$(cutoff "$older_than")
sha_cutoff=$(cutoff "$sha_older_than")

tmp_base=${GHCR_CLEANUP_TMP:-${RUNNER_TEMP:-${TMPDIR:-/tmp}}}
mkdir -p "$tmp_base"
work=$(mktemp -d "$tmp_base/ghcr-cleanup.XXXXXX")
cleanup() { rm -rf -- "$work"; }
trap cleanup EXIT

# Fetch every page before making a deletion decision. gh api --paginate prints
# one JSON array per page; jq -s adds those arrays into one package listing.
# GHCR can repeat a row when its listing changes between page requests. Collapse
# only identical records for the same ID; conflicting IDs or digests still abort
# rather than choosing an arbitrary version to delete.
url=$versions_api
if [[ $url == *\?* ]]; then url="${url}&per_page=100"; else url="${url}?per_page=100"; fi
"$GH" api --paginate "$url" >"$work/pages.json"
"$JQ" -s 'add // []' "$work/pages.json" >"$work/versions.raw.json"
"$JQ" -e 'type == "array" and all(.[]; (.id | type == "number") and (.name | type == "string") and (.metadata.container.tags | type == "array"))' \
  "$work/versions.raw.json" >/dev/null || die 'unexpected package versions response'
"$JQ" '
  [.[] | {id, digest: .name, updated_at, tags: (.metadata.container.tags // [])}]
  | group_by(.id)
  | map(
      . as $group |
      if ($group | unique | length) == 1 then $group[0]
      else error("conflicting package version id " + ($group[0].id | tostring))
      end
    )
' "$work/versions.raw.json" >"$work/versions.json"
# GitHub timestamps are ISO-8601. Fractional seconds are accepted as well;
# an absent or malformed timestamp makes the version ineligible for deletion.
"$JQ" -r '
  def epoch:
    (.updated_at // "") as $t |
    if $t == "" then ""
    else (try ($t | sub("[.][0-9]+Z$"; "Z") | fromdateiso8601) catch "")
    end;
  .[] | [.id, .digest, epoch, (.tags | length)] | @tsv
' "$work/versions.json" >"$work/versions.tsv"
"$JQ" -r '.[] as $v | $v.tags[] | [$v.digest, .] | @tsv' \
  "$work/versions.json" >"$work/tags.tsv"

declare -a digests=()
declare -A id_of=() epoch_of=() tag_count=() tag_sha=() tag_other=() protected=()
while IFS=$'\t' read -r id digest epoch count; do
  [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || die "invalid package digest: $digest"
  [[ -z ${id_of[$digest]+present} ]] || die "duplicate package digest: $digest"
  digests+=("$digest")
  id_of[$digest]=$id
  epoch_of[$digest]=$epoch
  tag_count[$digest]=0
  tag_sha[$digest]=0
  tag_other[$digest]=0
  protected[$digest]=0
done <"$work/versions.tsv"

sha_re='^sha-[0-9a-f]+$'
protected_re=${PROTECTED_TAGS:-'^(edge|latest|[0-9][0-9A-Za-z.-]*)$'}
while IFS=$'\t' read -r digest tag; do
  [[ -n ${id_of[$digest]+present} ]] || die "tag for unknown version: $digest"
  tag_count[$digest]=$(( ${tag_count[$digest]} + 1 ))
  if [[ $tag =~ $sha_re ]]; then
    tag_sha[$digest]=$(( ${tag_sha[$digest]} + 1 ))
  else
    tag_other[$digest]=$(( ${tag_other[$digest]} + 1 ))
  fi
  if [[ $tag =~ $protected_re ]]; then protected[$digest]=1; fi
done <"$work/tags.tsv"

# Fetch and validate every manifest before planning. A failed read aborts the
# run, rather than risking deletion of a child whose parent could not be read.
# Ten readers match the old action's registry fan-out; each batch is waited for
# completely so a failure cannot leave writers using a removed temporary dir.
"$JQ" -r '.[].digest' "$work/versions.json" >"$work/digests.txt"
mapfile -t digest_list <"$work/digests.txt"
fetch_manifest() {
  local digest=$1 manifest_file
  manifest_file=$work/manifest-$digest.json
  if ! "$DOCKER" buildx imagetools inspect --raw "$image@$digest" >"$manifest_file" 2>"$manifest_file.err"; then
    # GHCR can still list a soft-deleted/untagged version after its manifest
    # has disappeared. Only that explicit not-found case is a leaf candidate;
    # auth, rate-limit and other registry errors still abort the run.
    if [[ ${tag_count[$digest]:-0} -eq 0 ]] && grep -Eq 'not found|MANIFEST_UNKNOWN|404' "$manifest_file.err"; then
      : >"$work/missing-$digest"
      printf '%s\n' '{"schemaVersion":2}' >"$manifest_file"
    else
      cat "$manifest_file.err" >&2
      return 1
    fi
  fi
  "$JQ" -e 'type == "object"' "$manifest_file" >/dev/null || die "invalid manifest for $digest"
  "$JQ" -c --arg digest "$digest" '{digest: $digest, manifest: .}' \
    "$manifest_file" >"$work/manifest-$digest.jsonl"
}
declare -a fetch_pids=()
wait_fetch_batch() {
  local pid failed=0
  for pid in "${fetch_pids[@]}"; do
    if ! wait "$pid"; then failed=1; fi
  done
  fetch_pids=()
  ((failed == 0)) || die 'a registry manifest read failed'
}
for digest in "${digest_list[@]}"; do
  fetch_manifest "$digest" &
  fetch_pids+=("$!")
  if [[ ${#fetch_pids[@]} -eq 10 ]]; then wait_fetch_batch; fi
done
if [[ ${#fetch_pids[@]} -gt 0 ]]; then wait_fetch_batch; fi
declare -A missing_manifest=()
for digest in "${digest_list[@]}"; do
  [[ ! -e $work/missing-$digest ]] || missing_manifest[$digest]=1
done
: >"$work/manifests.jsonl"
for digest in "${digest_list[@]}"; do
  cat "$work/manifest-$digest.jsonl" >>"$work/manifests.jsonl"
done

# Edges point from a parent/subject to the versions which depend on it. In
# addition to index children, include OCI subject referrers and the cosign
# sha256-<digest>[.suffix] tags. The latter are not needed for the usual
# buildx attestations, but make the protection complete for older images.
"$JQ" -n --slurpfile versions "$work/versions.json" \
  --slurpfile manifests "$work/manifests.jsonl" -r '
  ([
    $manifests[] as $m |
    ($m.manifest.manifests // [])[] as $c |
    select($c.digest? != null) |
    {from: $m.digest, to: $c.digest, kind: "child"}
  ] + [
    $manifests[] as $m |
    ($m.manifest.subject.digest // empty) as $subject |
    {from: $subject, to: $m.digest, kind: "subject"}
  ] + [
    $versions[0][] as $v |
    $v.tags[] as $tag |
    select($tag | test("^sha256-[0-9a-f]{64}")) |
    {from: ("sha256:" + $tag[7:71]), to: $v.digest, kind: "tag"}
  ])[] | [.from, .to, .kind] | @tsv
' >"$work/edges.tsv"

declare -A adjacency=() non_top=()
while IFS=$'\t' read -r from to kind; do
  [[ $from =~ ^sha256:[0-9a-f]{64}$ && $to =~ ^sha256:[0-9a-f]{64}$ ]] \
    || die "invalid manifest reference: $from -> $to"
  if [[ -n ${adjacency[$from]:-} ]]; then
    adjacency[$from]+=" $to"
  else
    adjacency[$from]=$to
  fi
  case $kind in
    child|subject) non_top[$to]=1 ;;
    tag)
      # A fallback referrer is not a stand-alone cleanup candidate when its
      # parent is listed. If the parent is already absent, keeping it is the
      # conservative choice too.
      non_top[$to]=1 ;;
  esac
done <"$work/edges.tsv"

# Select only top-level versions for the two rules. Children and referrers are
# reached through the graph when their parent is deleted, just as they were by
# the old action. A mixed sha/non-sha image is left alone here: its protected
# or other tag must not be removed accidentally by a version deletion.
declare -A candidate=()
for digest in "${digests[@]}"; do
  [[ -z ${non_top[$digest]:-} ]] || continue
  epoch=${epoch_of[$digest]}
  [[ $epoch =~ ^[0-9]+$ ]] || continue
  if [[ $rule == untagged || $rule == all ]]; then
    if [[ ${tag_count[$digest]} -eq 0 && $epoch -lt $untagged_cutoff ]]; then
      candidate[$digest]=1
    fi
  fi
  if [[ $rule == sha || $rule == all ]]; then
    if [[ ${tag_count[$digest]} -gt 0 && ${tag_sha[$digest]} -eq ${tag_count[$digest]} && ${protected[$digest]:-0} -eq 0 && $epoch -lt $sha_cutoff ]]; then
      candidate[$digest]=1
    fi
  fi
done

# Work-list closure, preserving parent-before-child order. The global CLOSURE
# array is intentional: Bash namerefs make empty-array calls unnecessarily
# fragile under set -u.
closure() {
  local -a queue=() children=()
  local -A seen=()
  local digest child i
  CLOSURE=()
  for digest in "$@"; do
    if [[ -z ${seen[$digest]:-} ]]; then
      seen[$digest]=1
      queue+=("$digest")
    fi
  done
  for ((i = 0; i < ${#queue[@]}; i++)); do
    digest=${queue[$i]}
    children=()
    if [[ -n ${adjacency[$digest]:-} ]]; then
      read -r -a children <<<"${adjacency[$digest]}"
    fi
    for child in "${children[@]}"; do
      if [[ -z ${seen[$child]:-} ]]; then
        seen[$child]=1
        queue+=("$child")
      fi
    done
  done
  CLOSURE=("${queue[@]}")
}

# Start with protected tags as mandatory keeps. Then repeatedly remove any
# candidate reachable from a version which stays. Adding the protected closure
# to the mandatory set handles shared children and nested indexes without
# ever deleting a child of a kept index.
declare -A forced=()
for digest in "${digests[@]}"; do
  [[ ${protected[$digest]:-0} -eq 1 ]] && forced[$digest]=1
done
iterations=0
while :; do
  candidate_roots=()
  for digest in "${digests[@]}"; do
    [[ -z ${candidate[$digest]:-} ]] || candidate_roots+=("$digest")
  done
  closure "${candidate_roots[@]}"
  delete_closure=("${CLOSURE[@]}")
  declare -A in_delete=()
  for digest in "${delete_closure[@]}"; do in_delete[$digest]=1; done
  keep_roots=()
  for digest in "${digests[@]}"; do
    if [[ -z ${in_delete[$digest]:-} || -n ${forced[$digest]:-} ]]; then
      keep_roots+=("$digest")
    fi
  done
  closure "${keep_roots[@]}"
  protected_closure=("${CLOSURE[@]}")
  declare -A protected_set=()
  for digest in "${protected_closure[@]}"; do protected_set[$digest]=1; done

  changed=0
  for digest in "${candidate_roots[@]}"; do
    if [[ -n ${protected_set[$digest]:-} ]]; then
      unset "candidate[$digest]"
      changed=1
    fi
  done
  for digest in "${protected_closure[@]}"; do
    if [[ -z ${forced[$digest]:-} ]]; then
      forced[$digest]=1
      changed=1
    fi
  done
  ((changed == 0)) && break
  iterations=$((iterations + 1))
  ((iterations > ${#digests[@]} + 1)) && die 'protection fixpoint did not converge'
done

# A missing manifest is acceptable only when the version is already scheduled
# for deletion and no kept version references it. If a kept index references a
# missing child, its own children cannot be discovered safely: fail closed.
for digest in "${!missing_manifest[@]}"; do
  if [[ -n ${protected_set[$digest]:-} ]]; then
    die "manifest for $digest is missing and is referenced by a version that stays"
  fi
  [[ -n ${in_delete[$digest]:-} ]] || die "missing manifest for $digest is not scheduled for deletion"
  printf 'warning: manifest for %s is absent; treating the scheduled deletion as a leaf\n' "$digest" >&2
done

# Only listed versions can be deleted; references to an already missing
# manifest are useful for protection but are not package versions themselves.
delete_set=()
for digest in "${delete_closure[@]}"; do
  [[ -n ${id_of[$digest]+present} ]] || continue
  [[ -z ${protected_set[$digest]:-} ]] || continue
  [[ -z ${forced[$digest]:-} ]] || continue
  delete_set+=("$digest")
done
: >"$work/delete.tsv"
for digest in "${delete_set[@]}"; do
  printf '%s\t%s\n' "${id_of[$digest]}" "$digest" >>"$work/delete.tsv"
done
if [[ -n $plan_file ]]; then
  mkdir -p "$(dirname "$plan_file")"
  cp "$work/delete.tsv" "$plan_file"
fi

count=${#delete_set[@]}
printf 'rule=%s dry-run=%s versions=%d delete=%d\n' \
  "$rule" "$dry_run" "${#digests[@]}" "$count"
if [[ $dry_run == true ]]; then
  while IFS=$'\t' read -r id digest; do
    printf 'would delete id=%s digest=%s\n' "$id" "$digest"
  done <"$work/delete.tsv"
else
  while IFS=$'\t' read -r id digest; do
    printf 'delete id=%s digest=%s\n' "$id" "$digest"
    "$GH" api --method DELETE "$delete_api/$id"
  done <"$work/delete.tsv"
fi
if [[ -n ${GITHUB_OUTPUT:-} ]]; then
  printf 'deleted-count=%s\n' "$count" >>"$GITHUB_OUTPUT"
fi
