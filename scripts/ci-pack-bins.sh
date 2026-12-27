#!/usr/bin/env bash
# build-tests: packs ONE test-binary archive per job group (owner 2026-12-27: the one archive for every
# job made each job download all ~65 binaries to run 10-30 % of them). The groups and their suites are
# scripts/ci-cells.sh --bin-groups; each archive holds exactly those suites' binaries, their lines of the
# manifest and the engine, in the layout the jobs already unpack (ci-bins/ci-manifest.tsv,
# ci-bins/deps/<exe>, ci-bins/lazyview), so no run step changes.
#
#   scripts/ci-pack-bins.sh <ci-bins dir> <out dir> [group...]
#     writes <out dir>/<group>/test-bins.tar.zst (build-tests uploads each as artifact test-bins-<group>)
#     and prints one line per group: suites, bytes unpacked, bytes packed, seconds. build-tests packs every
#     group; naming groups packs only those (a build of fewer suites: a local check, a runner trial).
#
# A suite a group names that the build does not have is an error here (the build and the map disagree);
# a suite a job runs that its group lacks fails that job's step (scripts/ci-run-binaries.sh refuses a
# suite missing from the manifest) and, before any run, scripts/ci-cells.sh --self-test rule 12.
# Staging uses hard links (same file system as the build), so the only bytes written are the archives.
# zstd -3 -T0, the level and threads of the one archive before it (the ci.yml comment of this step
# keeps that measurement).
set -euo pipefail
[ $# -ge 2 ] || { echo "usage: scripts/ci-pack-bins.sh <ci-bins dir> <out dir> [group...]" >&2; exit 2; }
src=${1%/}; out=${2%/}; shift 2
m="$src/ci-manifest.tsv"; base=$(dirname "$src")   # manifest paths are relative to the directory holding ci-bins/
[ -s "$m" ] || { echo "::error title=pack::$m missing or empty" >&2; exit 1; }
[ -f "$src/lazyview" ] || { echo "::error title=pack::$src/lazyview (the engine) missing" >&2; exit 1; }
command -v zstd > /dev/null || { echo "::error title=pack::zstd missing on the runner" >&2; exit 1; }
# CI_BIN_GROUPS: a file holding that listing already (build-tests lists it while cargo builds)
if [ -n "${CI_BIN_GROUPS:-}" ]; then groups=$(cat "$CI_BIN_GROUPS"); else groups=$(scripts/ci-cells.sh --bin-groups); fi
[ -n "$groups" ] || { echo "::error title=pack::scripts/ci-cells.sh --bin-groups printed no group" >&2; exit 1; }
if [ $# -gt 0 ]; then
  for g in "$@"; do grep -q "^$g	" <<<"$groups" || { echo "::error title=pack::no group $g in scripts/ci-cells.sh --bin-groups" >&2; exit 1; }; done
  groups=$(awk -F'\t' -v want=" $* " 'index(want, " " $1 " ")' <<<"$groups")
fi
rm -rf "$out/.stage"; mkdir -p "$out/.stage"
total=0
while IFS=$'\t' read -r g suites; do
  [ -n "$g" ] || continue
  st="$out/.stage/$g"; mkdir -p "$st/ci-bins/deps" "$out/$g"
  ln "$src/lazyview" "$st/ci-bins/lazyview" 2> /dev/null || cp "$src/lazyview" "$st/ci-bins/lazyview"
  n=0
  for s in $suites; do
    p=$(awk -F'\t' -v n="$s" '$1 == n { print $2; exit }' "$m")
    [ -n "$p" ] || { echo "::error title=pack::archive $g names suite $s, which is not in $m (scripts/ci-cells.sh --bin-groups and the build disagree)" >&2; exit 1; }
    ln "$base/$p" "$st/ci-bins/deps/" 2> /dev/null || cp "$base/$p" "$st/ci-bins/deps/"
    printf '%s\t%s\n' "$s" "$p" >> "$st/ci-bins/ci-manifest.tsv"
    n=$((n + 1))
  done
  [ "$n" -gt 0 ] || { echo "::error title=pack::archive $g holds no suite" >&2; exit 1; }
  sort -u -k1,1 -o "$st/ci-bins/ci-manifest.tsv" "$st/ci-bins/ci-manifest.tsv"
  t0=$SECONDS
  tar -C "$st" -cf - ci-bins | zstd -3 -T0 -q -o "$out/$g/test-bins.tar.zst"
  ub=$(du -sbL "$st/ci-bins" | cut -f1); pb=$(stat -c %s "$out/$g/test-bins.tar.zst"); total=$((total + pb))
  printf 'test-bins-%s: %d suites, %d B unpacked -> %d B packed in %d s\n' "$g" "$n" "$ub" "$pb" "$((SECONDS - t0))"
done <<<"$groups"
rm -rf "$out/.stage"
echo "all archives: $total B packed"
