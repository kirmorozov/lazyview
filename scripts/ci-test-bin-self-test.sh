#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
repo=$PWD
fix=$(mktemp -d "${TMPDIR:-/tmp}/ci-test-bin-selftest.XXXXXX")
trap 'rm -rf "$fix"' EXIT
mkdir -p "$fix/ci-bins/deps"
passes=0
prefix=alpha::
beta_prefix=beta::
nested_prefix=nested::
fail() { echo "FAIL: $*" >&2; exit 1; }
run_case() {
  local label=$1 want_rc=$2 want_text=$3; shift 3
  local out rc
  if out=$("$@" 2>&1); then rc=0; else rc=$?; fi
  [ "$rc" -eq "$want_rc" ] || { printf '%s\n' "$out" >&2; fail "$label: rc $rc, wanted $want_rc"; }
  if [ -n "$want_text" ] && ! grep -qF -- "$want_text" <<<"$out"; then
    printf '%s\n' "$out" >&2; fail "$label: missing '$want_text'"
  fi
  passes=$((passes + 1))
}
assert_eq() {
  [ "$1" = "$2" ] || fail "$3: got '$1', wanted '$2'"
  passes=$((passes + 1))
}
assert_contains() {
  grep -qF -- "$2" <<<"$1" || fail "$3: missing '$2'"
  passes=$((passes + 1))
}
run_fixture() { (cd "$fix" && env FIX_RECORD="$fix/record" "$@"); }
run_repo() { (cd "$repo" && env "$@"); }
mkdir -p "$fix/bin"
cat >"$fix/bin/zstd" <<'STUB'
#!/usr/bin/env bash
set -u
out=
while [ $# -gt 0 ]; do
  if [ "$1" = "-o" ]; then out=$2; shift 2; else shift; fi
done
[ -n "$out" ] || exit 2
cat >"$out"
STUB
chmod +x "$fix/bin/zstd"

cat >"$fix/ci-bins/deps/shared" <<'STUB'
#!/usr/bin/env bash
set -u
if [ "${1:-}" = "--list" ]; then
  case ${0##*/} in
    shared)
      alpha_prefix=alpha:: beta_prefix=beta::
      printf '%s\n' "${alpha_prefix}alpha_case: test" "${alpha_prefix}alpha_case_extra: test" "${beta_prefix}beta_case: test" ;;
    gamma) printf '%s\n' 'gamma_case: test' ;;
    nested) printf '%s\n' 'nested::alpha_case: test' 'other::alpha_case: test' ;;
  esac
  exit 0
fi
printf '%s|%s\n' "${0##*/}" "$*" >>"${FIX_RECORD:?}"
printf 'test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured\n'
STUB
cp "$fix/ci-bins/deps/shared" "$fix/ci-bins/deps/gamma"
cp "$fix/ci-bins/deps/shared" "$fix/ci-bins/deps/nested"
chmod +x "$fix/ci-bins/deps/shared" "$fix/ci-bins/deps/gamma" "$fix/ci-bins/deps/nested"
printf '#!/usr/bin/env bash\nexit 0\n' >"$fix/ci-bins/lazyview"
chmod +x "$fix/ci-bins/lazyview"
cat >"$fix/ci-bins/ci-manifest.tsv" <<'EOF'
alpha	ci-bins/deps/shared	alpha::	integration-a
beta	ci-bins/deps/shared	beta::	integration-a
gamma	ci-bins/deps/gamma	-	integration-b
EOF
printf 'integration-a\talpha beta\nintegration-b\tgamma\n' >"$fix/groups.tsv"

: >"$fix/record"
run_case 'exact filter rewrite' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --exact alpha_case
assert_eq "$(cat "$fix/record")" "shared|--exact ${prefix}alpha_case" 'exact filter was not qualified'
: >"$fix/record"
run_case 'substring filter rewrite' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --color never alpha_sub
assert_eq "$(cat "$fix/record")" "shared|--color never ${prefix}alpha_sub" 'substring filter was not qualified'
: >"$fix/record"
run_case 'whole-suite filter and skip rewrite' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --test-threads=1 --skip old_skip
assert_eq "$(cat "$fix/record")" "shared|--test-threads=1 --skip ${prefix}old_skip ${prefix}" 'whole-suite filter or skip was not qualified'
: >"$fix/record"
run_case 'equals-form skip rewrite' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --skip=old_skip
assert_eq "$(cat "$fix/record")" "shared|--skip=${prefix}old_skip ${prefix}" 'equals-form skip was not qualified'
printf 'gamma\tci-bins/deps/gamma\n' >"$fix/legacy.tsv"
: >"$fix/record"
run_case 'legacy manifest remains 1:1' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" legacy.tsv gamma -- --exact gamma_case
assert_eq "$(cat "$fix/record")" 'gamma|--exact gamma_case' 'legacy exact filter changed'
: >"$fix/record"
run_case 'already qualified exact name is not prefixed twice' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --exact "${prefix}alpha_case"
assert_eq "$(cat "$fix/record")" "shared|--exact ${prefix}alpha_case" 'qualified exact name changed'
: >"$fix/record"
run_case 'nested old module name is qualified once' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --exact "${nested_prefix}alpha_case"
assert_eq "$(cat "$fix/record")" "shared|--exact ${prefix}${nested_prefix}alpha_case" 'nested old module name was not qualified'
: >"$fix/record"
run_case 'short libtest option is not a filter' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- -h
assert_eq "$(cat "$fix/record")" "shared|-h ${prefix}" 'short option was qualified as a test name'
: >"$fix/record"
run_case 'list inventory is not given a suite filter' 0 '' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --color never --list
assert_eq "$(cat "$fix/record")" 'shared|--color never --list' 'list inventory was given a suite filter'
: >"$fix/record"
run_case 'missing skip value is red' 1 '--skip needs a test name' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --skip
: >"$fix/record"
run_case 'missing option value is red' 1 'an option is missing its value' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha -- --color --exact alpha_case
: >"$fix/record"
run_case 'missing suite does not stop later suites' 1 'suite "missing"' run_fixture bash "$repo/scripts/ci-run-binaries.sh" ci-bins/ci-manifest.tsv alpha missing gamma -- --exact alpha_case
assert_contains "$(cat "$fix/record")" "shared|--exact ${prefix}alpha_case" 'first suite did not run'
assert_contains "$(cat "$fix/record")" 'gamma|--exact alpha_case' 'later suite did not run after a missing suite'

printf 'alpha alpha_case\nbeta beta_case\n' >"$fix/slow.txt"
: >"$fix/children.txt"
run_case 'slow and child lists use exact physical names' 0 '' run_fixture CI_SLOW_LIST="$fix/slow.txt" CI_CHILD_LIST="$fix/children.txt" bash "$repo/scripts/ci-run-binaries.sh" --check-slow-list ci-bins/ci-manifest.tsv
printf 'alpha alpha\n' >"$fix/bad-slow.txt"
run_case 'slow list rejects substring-only matches' 1 'matches 0 tests' run_fixture CI_SLOW_LIST="$fix/bad-slow.txt" CI_CHILD_LIST="$fix/children.txt" bash "$repo/scripts/ci-run-binaries.sh" --check-slow-list ci-bins/ci-manifest.tsv
printf 'nested\tci-bins/deps/nested\n' >"$fix/nested.tsv"
printf 'nested nested::alpha_case\n' >"$fix/nested-slow.txt"
run_case 'fully qualified nested slow-list name' 0 '' run_fixture CI_SLOW_LIST="$fix/nested-slow.txt" CI_CHILD_LIST="$fix/children.txt" bash "$repo/scripts/ci-run-binaries.sh" --check-slow-list "$fix/nested.tsv"
printf 'nested alpha_case\n' >"$fix/ambiguous-slow.txt"
run_case 'bare nested name rejects ambiguous matches' 1 'matches 2 tests' run_fixture CI_SLOW_LIST="$fix/ambiguous-slow.txt" CI_CHILD_LIST="$fix/children.txt" bash "$repo/scripts/ci-run-binaries.sh" --check-slow-list "$fix/nested.tsv"

run_case 'archive packing deduplicates a shared executable' 0 'physical binaries: 1' run_fixture PATH="$fix/bin:$PATH" CI_BIN_GROUPS="$fix/groups.tsv" bash "$repo/scripts/ci-pack-bins.sh" ci-bins packed
entries=$(tar -tf "$fix/packed/integration-a/test-bins.tar.zst")
assert_eq "$(printf '%s\n' "$entries" | grep -c -x 'ci-bins/deps/shared' || true)" 1 'shared executable occurs more than once in archive'
packed_manifest=$(tar -xOf "$fix/packed/integration-a/test-bins.tar.zst" ci-bins/ci-manifest.tsv)
assert_contains "$packed_manifest" $'alpha\tci-bins/deps/shared\talpha::\tintegration-a' 'alpha map row missing from archive'
assert_contains "$packed_manifest" $'beta\tci-bins/deps/shared\tbeta::\tintegration-a' 'beta map row missing from archive'
printf 'alpha\tci-bins/deps/shared\t-\tintegration-a\nbeta\tci-bins/deps/shared\t-\tintegration-a\n' >"$fix/ambiguous.tsv"
mkdir -p "$fix/ambiguous-ci-bins"
cp "$fix/ci-bins/lazyview" "$fix/ambiguous-ci-bins/lazyview"
cp "$fix/ambiguous.tsv" "$fix/ambiguous-ci-bins/ci-manifest.tsv"
run_case 'packing rejects an ambiguous shared executable' 1 'without a module prefix' run_fixture PATH="$fix/bin:$PATH" CI_BIN_GROUPS="$fix/groups.tsv" bash "$repo/scripts/ci-pack-bins.sh" "$fix/ambiguous-ci-bins" packed-bad

printf 'alpha\tci-bins/deps/alpha\nbeta\tci-bins/deps/beta\ngamma\tci-bins/deps/gamma\nread_endpoint\tci-bins/deps/read_endpoint\n' >"$fix/map-input.tsv"
expected=$(printf 'alpha\tci-bins/deps/alpha\t-\tintegration-a\nbeta\tci-bins/deps/beta\t-\tintegration-a\ngamma\tci-bins/deps/gamma\t-\tintegration-b\nread_endpoint\tci-bins/deps/read_endpoint\t-\t-')
mapped=$(run_repo CI_BIN_GROUPS="$fix/groups.tsv" bash scripts/ci-cells.sh --suite-map "$fix/map-input.tsv")
assert_eq "$mapped" "$expected" 'suite map did not add prefixes and archive groups'
mapped=$(run_repo CI_BIN_GROUPS="$fix/groups.tsv" bash scripts/ci-cells.sh --suite-map "$fix/ci-bins/ci-manifest.tsv")
assert_eq "$mapped" "$(cat "$fix/ci-bins/ci-manifest.tsv")" 'suite map changed an existing physical mapping'

printf 'alpha\talpha\t-\nbeta\tbeta\t-\ngamma\tgamma\t-\nread_endpoint\tread_endpoint\t-\n' >"$fix/logical.map"
cat >"$fix/artifacts.tsv" <<'EOF'
alpha	ci-bins/deps/alpha
beta	ci-bins/deps/beta
gamma	ci-bins/deps/gamma
read_endpoint	ci-bins/deps/read_endpoint
EOF
mapped=$(run_repo CI_BIN_GROUPS="$fix/groups.tsv" bash scripts/ci-cells.sh --suite-map "$fix/logical.map" "$fix/artifacts.tsv")
assert_eq "$mapped" "$expected" 'two-file suite map did not join logical and physical inventories'
cat >"$fix/alias.map" <<EOF
alpha	shared	${prefix}
beta	shared	${beta_prefix}
gamma	gamma	-
EOF
cat >"$fix/alias-artifacts.tsv" <<'EOF'
shared	ci-bins/deps/shared
gamma	ci-bins/deps/gamma
EOF
mapped=$(run_repo CI_BIN_GROUPS="$fix/groups.tsv" bash scripts/ci-cells.sh --suite-map "$fix/alias.map" "$fix/alias-artifacts.tsv")
expected_alias=$(printf 'alpha\tci-bins/deps/shared\t%s\tintegration-a\nbeta\tci-bins/deps/shared\t%s\tintegration-a\ngamma\tci-bins/deps/gamma\t-\tintegration-b' "$prefix" "$beta_prefix")
assert_eq "$mapped" "$expected_alias" 'suite map did not preserve aliases and module prefixes'
printf 'alpha\tmissing\t-\n' >"$fix/missing.map"
printf 'alpha\tci-bins/deps/alpha\n' >"$fix/only-alpha-artifacts.tsv"
run_case 'suite map rejects a missing physical target' 1 'not in' run_repo CI_BIN_GROUPS="$fix/groups.tsv" bash scripts/ci-cells.sh --suite-map "$fix/missing.map" "$fix/only-alpha-artifacts.tsv"

echo "ci-test-bin self-test: PASS ($passes cases)"
