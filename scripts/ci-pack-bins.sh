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
declare -A packed_paths=() packed_dests=() packed_logical=() packed_unprefixed=()
while IFS=$'\t' read -r g suites; do
  [ -n "$g" ] || continue
  st="$out/.stage/$g"; mkdir -p "$st/ci-bins/deps" "$out/$g"
  ln "$src/lazyview" "$st/ci-bins/lazyview" 2> /dev/null || cp "$src/lazyview" "$st/ci-bins/lazyview"
  packed_paths=(); packed_dests=(); packed_logical=(); packed_unprefixed=()
  n=0; physical=0
  for s in $suites; do
    row=$(awk -F'\t' -v n="$s" '$1 == n { print; exit }' "$m")
    [ -n "$row" ] || { echo "::error title=pack::archive $g names suite $s, which is not in $m (scripts/ci-cells.sh --bin-groups and the build disagree)" >&2; exit 1; }
    IFS=$'\t' read -r logical p prefix archive_groups <<<"$row"
    [ -n "$p" ] || { echo "::error title=pack::archive $g suite $s has no executable path" >&2; exit 1; }
    prefix=${prefix:-}; [ "$prefix" = "-" ] && prefix=
    if [ -n "${packed_logical[$logical]+yes}" ]; then
      echo "::error title=pack::archive $g has duplicate logical suite $logical" >&2; exit 1
    fi
    packed_logical[$logical]=1
    if [ -n "${packed_paths[$p]+yes}" ] && { [ -z "$prefix" ] || [ -n "${packed_unprefixed[$p]+yes}" ]; }; then
      echo "::error title=pack::archive $g shares $p without a module prefix on every logical row" >&2; exit 1
    fi
    [ -n "$prefix" ] || packed_unprefixed[$p]=1
    dest="ci-bins/deps/$(basename "$p")"
    if [ -z "${packed_paths[$p]+yes}" ]; then
      if [ -n "${packed_dests[$dest]+yes}" ] && [ "${packed_dests[$dest]}" != "$p" ]; then
        echo "::error title=pack::archive $g has two different executables named $(basename "$p")" >&2; exit 1
      fi
      ln "$base/$p" "$st/$dest" 2> /dev/null || cp "$base/$p" "$st/$dest"
      packed_paths[$p]=1; packed_dests[$dest]=$p; physical=$((physical + 1))
    fi
    printf '%s\n' "$row" >> "$st/ci-bins/ci-manifest.tsv"
    n=$((n + 1))
  done
  [ "$n" -gt 0 ] || { echo "::error title=pack::archive $g holds no suite" >&2; exit 1; }
  sort -u -o "$st/ci-bins/ci-manifest.tsv" "$st/ci-bins/ci-manifest.tsv"
  t0=$SECONDS
  tar -C "$st" -cf - ci-bins | zstd -3 -T0 -q -o "$out/$g/test-bins.tar.zst"
  ub=$(du -sbL "$st/ci-bins" | cut -f1); pb=$(stat -c %s "$out/$g/test-bins.tar.zst"); total=$((total + pb))
  printf 'test-bins-%s: %d suites, %d B unpacked -> %d B packed in %d s\n' "$g" "$n" "$ub" "$pb" "$((SECONDS - t0))"
  printf 'test-bins-%s physical binaries: %d\n' "$g" "$physical"
done <<<"$groups"
rm -rf "$out/.stage"
echo "all archives: $total B packed"
