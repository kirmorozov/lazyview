#!/usr/bin/env bash
# build-tests: one test-binary archive per job group (scripts/ci-cells.sh --bin-groups, or the file
# CI_BIN_GROUPS): the group's binaries, their manifest lines and the engine, in the ci-bins/ layout.
#   scripts/ci-pack-bins.sh <ci-bins dir> <out dir> [group...]  -> <out dir>/<group>/test-bins.tar.zst
set -euo pipefail
[ $# -ge 2 ] || { echo "usage: scripts/ci-pack-bins.sh <ci-bins dir> <out dir> [group...]" >&2; exit 2; }
src=${1%/}; out=${2%/}; shift 2
m="$src/ci-manifest.tsv"; base=$(dirname "$src")   # manifest paths are relative to it
[ -s "$m" ] || { echo "::error title=pack::$m missing or empty" >&2; exit 1; }
[ -f "$src/lazyview" ] || { echo "::error title=pack::$src/lazyview (the engine) missing" >&2; exit 1; }
command -v zstd > /dev/null || { echo "::error title=pack::zstd missing on the runner" >&2; exit 1; }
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
