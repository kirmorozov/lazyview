"""Production line coverage from an lcov file (used by scripts/coverage.sh): src/ files only, minus inline
#[cfg(test)] modules and test-only files (#![cfg(test)], and every module a `#[cfg(test)] mod x;` includes).
Usage: coverage-summary.py [--category NAME] [--json PATH] <cov.lcov> <repo root> <sha> <servers> <suite summary file>
        writes summary.json beside the lcov unless --json names the path.
NAME is the category of the profile set this lcov came from (scripts/coverage.sh keeps one .profraw set and one
.profdata per category, all from one instrumented build): "integration" counts only the integration suites against
real servers, "unit" only the lib + bin unit tests, and "combined" both -- the shape the owner's 90 % bar of
2026-11-05 was measured on, which is also what the local one-shot measures, so it stays the default and keeps the
headline wording docs/development.md quotes ("Production line coverage: X %")."""
import json, os, re, sys

args = sys.argv[1:]
category, json_out = "combined", None
while args and args[0].startswith("--"):
    if args[0] == "--category":
        category, args = args[1], args[2:]
    elif args[0] == "--json":
        json_out, args = args[1], args[2:]
    else:
        raise SystemExit("coverage-summary.py: unknown flag %s" % args[0])
lcov, root, sha, flavors, suites = args[:5]
HEADLINE = {"integration": "Integration-only production line coverage",
            "unit": "Unit-only production line coverage",
            "combined": "Production line coverage"}
# What ran to make the number, read straight off the category: the point of the split is that a reader of the
# nightly summary never has to guess whether the lib tests are in a figure.
TESTS = {"integration": "every integration suite of the nightly cells, no lib/unit test in it: ",
         "unit": "the lib + bin unit tests only, no integration suite: ",
         "combined": "lib tests + every integration suite on "}
if category not in HEADLINE:
    raise SystemExit("coverage-summary.py: unknown category %r (integration, unit, combined)" % category)


def test_ranges(path):
    """Line ranges (1-based, inclusive) of #[cfg(test)] items, found by brace matching."""
    try:
        lines = open(path, encoding="utf-8").read().split("\n")
    except OSError:
        return [], False
    if any(l.strip().startswith("#![cfg(test)]") for l in lines[:40]):
        return [], True
    out, i = [], 0
    while i < len(lines):
        if lines[i].strip().startswith("#[cfg(test)]"):
            j, depth, opened = i, 0, False
            while j < len(lines):
                code = re.sub(r'"(\\.|[^"\\])*"|//.*', "", lines[j])
                depth += code.count("{") - code.count("}")
                opened = opened or "{" in code
                if opened and depth <= 0:
                    break
                if not opened and code.rstrip().endswith(";") and j > i:
                    break
                j += 1
            out.append((i + 1, j + 1))
            i = j + 1
        else:
            i += 1
    return out, False


def test_only_files(root):
    """Repo-relative paths of the .rs files a test build alone compiles.

    `#[cfg(test)] mod tests;` pulls in a file the shipped binary never contains, and since the 2026-11-05 method
    was written the unit tests moved out of inline `#[cfg(test)] mod tests { }` blocks into files of their own --
    src/dedup/consumer/tests.rs and thirteen others, 11,287 instrumented lines, ~98 % of them "covered" by the
    tests themselves. Counting them as production code both inflates the unit figure (they are covered by
    definition) and deflates the integration one (they are unreachable from a suite).

    A file is test-only when every `mod` that names it is either gated (`#[cfg(test)] mod tests;`) or sits in a
    file that is itself test-only -- the second clause is transitive, and it is what catches the files the tests
    pull in from inside a test module: src/analyzer/tests.rs declares `#[path = "tests_rename.rs"] mod
    tests_rename;` with no cfg of its own, and tests_rename.rs is test code because everything that reaches it is
    test code. A production declaration of the same module name, from a file this rule keeps, puts it back."""
    decls = []            # (declarer rel, [candidate paths], gated)

    def candidates(from_rel, name):
        d = os.path.dirname(from_rel)
        stem = os.path.basename(from_rel)[:-3]
        base = d if stem in ("mod", "lib", "main") else f"{d}/{stem}"
        base = base.removeprefix("./")
        return (f"{base}/{name}.rs", f"{base}/{name}/mod.rs")

    mod_decl = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;")
    cfg_test = re.compile(r"^\s*#\[cfg\(\s*test\b")
    for dirpath, _dirs, names in os.walk(os.path.join(root, "src")):
        for n in sorted(names):
            if not n.endswith(".rs"):
                continue
            p = os.path.join(dirpath, n)
            rel = os.path.relpath(p, root).replace(os.sep, "/")
            try:
                lines = open(p, encoding="utf-8").read().split("\n")
            except OSError:
                continue
            for i, line in enumerate(lines):
                m = mod_decl.match(line)
                if not m:
                    continue
                # Is this declaration gated? The attribute may sit any number of lines above it, with other
                # attributes and blanks in between (#[cfg(test)] #[allow(...)] mod tests;). The same lookback
                # picks up #[path], because a #[path] declaration names a file the module path would never find:
                # src/analyzer/tests.rs pulls in tests_rename.rs that way, and a transitive rule that cannot see
                # the name cannot exclude it.
                gated, path_attr, j = False, None, i - 1
                while j >= 0:
                    prev = lines[j].strip()
                    if not prev:
                        j -= 1
                        continue
                    if cfg_test.match(prev):
                        gated = True
                    else:
                        pm = re.match(r'#\[path\s*=\s*"([^"]+)"', prev)
                        if pm:
                            path_attr = pm.group(1)
                        elif not prev.startswith("#"):
                            break
                    j -= 1
                cands = list(candidates(rel, m.group(1)))
                if path_attr:
                    # Relative to the directory of the file that declares it, which is where rustc looks.
                    cands.append(os.path.normpath(os.path.join(os.path.dirname(rel), path_attr))
                                 .replace(os.sep, "/"))
                decls.append((rel, tuple(cands), gated))

    # Fixpoint: `only` only grows (each round either promotes a file or stops), so this terminates.
    only = set()
    while True:
        gated, prod, from_only = set(), set(), set()
        for declarer, cands, is_gated in decls:
            if declarer in only:
                from_only.update(cands)
            elif is_gated:
                gated.update(cands)
            else:
                prod.update(cands)
        new = (gated | from_only) - prod
        if new == only:
            return only
        only = new


TEST_ONLY = test_only_files(os.path.abspath(root))
files, cur = {}, None
for line in open(lcov):
    if line.startswith("SF:"):
        cur = line[3:].strip(); files.setdefault(cur, {})
    elif line.startswith("DA:") and cur:
        n, c = line[3:].split(",")[:2]
        n, c = int(n), int(c)
        files[cur][n] = max(files[cur].get(n, 0), c)

rows, tot_l, tot_c = [], 0, 0
for path, da in files.items():
    rel = os.path.relpath(path, root) if path.startswith(root) else path
    if not rel.startswith("src/"):
        continue
    if rel in TEST_ONLY:
        continue          # compiled only into a test binary: the exclusion rule's "test-only files"
    ranges, test_only = test_ranges(os.path.join(root, rel))
    if test_only:
        continue
    keep = {n: c for n, c in da.items() if not any(a <= n <= b for a, b in ranges)}
    l, c = len(keep), sum(1 for v in keep.values() if v > 0)
    if l == 0:
        continue
    rows.append((rel, l, c)); tot_l += l; tot_c += c

pct = 100.0 * tot_c / tot_l if tot_l else 0.0
json.dump({"sha": sha, "category": category, "flavors": flavors, "lines": tot_l, "covered": tot_c,
           "percent": round(pct, 1),
           "files": {r: {"lines": l, "covered": c} for r, l, c in rows}},
          open(json_out or os.path.join(os.path.dirname(lcov), "summary.json"), "w"), indent=1)
print(f"# lazyview code coverage at {sha[:7]}\n")
print(f"**{HEADLINE[category]}: {pct:.1f} %** ({tot_c} of {tot_l} instrumented lines in src/, "
      f"inline test modules and test-only files excluded). Tests: {TESTS[category]}{flavors}.\n")
print("Suite runs:\n```")
try:
    print(open(suites).read().strip())
except OSError:
    print("(none)")
print("```\n\n| file | lines | covered | % |\n|---|---:|---:|---:|")
for rel, l, c in sorted(rows, key=lambda r: r[2] / r[1]):
    print(f"| {rel} | {l} | {c} | {100.0 * c / l:.1f} |")
