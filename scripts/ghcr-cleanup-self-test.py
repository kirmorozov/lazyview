#!/usr/bin/env python3
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = Path(os.environ.get("GHCR_CLEANUP_SCRIPT", ROOT / "scripts/ghcr-cleanup.sh")).resolve()
OLD = "2000-01-01T00:00:00Z"
YOUNG = "2999-01-01T00:00:00Z"


def digest(number):
    return f"sha256:{number:064x}"


class Fixture:
    def __init__(self, root):
        self.root = root
        (root / "manifests").mkdir(parents=True)
        (root / "missing").mkdir()
        (root / "tmp").mkdir()
        self.versions = []
        self.manifests = {}
        self.d = {}
        self._base_fixture()
        self.pages = [self.versions[:5], self.versions[5:]]
        self.write_pages()
        self.write_manifests()
        self.write_stubs()

    def version(self, name, tags, updated_at=OLD):
        number = len(self.versions) + 1
        self.d[name] = digest(number)
        self.versions.append({
            "id": number,
            "name": self.d[name],
            "updated_at": updated_at,
            "metadata": {"container": {"tags": tags}},
        })

    def manifest(self, name, children=()):
        value = {"schemaVersion": 2}
        if children:
            value["manifests"] = [{"digest": self.d[child]} for child in children]
        self.manifests[self.d[name]] = value

    def _base_fixture(self):
        self.version("keep-index", ["latest"])
        self.version("keep-child", [])
        self.version("recent-sha", ["sha-a1b2"], YOUNG)
        self.version("recent-child", [])
        self.version("old-sha", ["sha-b2c3"])
        self.version("old-child", [])
        self.version("old-untagged", [])
        self.version("young-untagged", [], YOUNG)
        self.version("mixed", ["sha-c3d4", "1.2.3"])
        self.version("mixed-child", [])
        self.manifest("keep-index", ["keep-child"])
        self.manifest("recent-sha", ["recent-child"])
        self.manifest("old-sha", ["old-child"])
        self.manifest("mixed", ["mixed-child"])
        for name in ("keep-child", "recent-child", "old-child", "old-untagged", "young-untagged", "mixed-child"):
            self.manifest(name)

    def write_pages(self):
        for number, page in enumerate(self.pages, 1):
            (self.root / f"page-{number}.json").write_text(json.dumps(page) + "\n")

    def write_manifests(self):
        for value_digest, value in self.manifests.items():
            (self.root / "manifests" / f"{value_digest}.json").write_text(json.dumps(value))

    def mark_missing(self, name):
        (self.root / "missing" / self.d[name]).touch()

    def write_stubs(self):
        gh = self.root / "gh"
        gh.write_text("""#!/usr/bin/env bash
set -euo pipefail
printf '%s\\n' "$*" >>"$STUB_DIR/gh.calls"
if [[ " $* " == *' --paginate '* ]]; then
  cat "$STUB_DIR"/page-*.json
else
  printf '{}\\n'
fi
""")
        docker = self.root / "docker"
        docker.write_text("""#!/usr/bin/env bash
set -euo pipefail
ref=${@: -1}
digest=${ref##*@}
if [[ -e $STUB_DIR/missing/$digest ]]; then
  printf 'ERROR: %s: not found\\n' "$digest" >&2
  exit 1
fi
cat "$STUB_DIR/manifests/$digest.json"
""")
        gh.chmod(0o755)
        docker.chmod(0o755)

    def run(self, rule="all"):
        env = os.environ.copy()
        env.pop("PROTECTED_TAGS", None)
        env.update({
            "STUB_DIR": str(self.root),
            "GH": str(self.root / "gh"),
            "DOCKER": str(self.root / "docker"),
            "JQ": "jq",
            "GHCR_CLEANUP_TMP": str(self.root / "tmp"),
            "OWNER": "testowner",
            "PACKAGE_NAME": "testpackage",
            "DRY_RUN": "true",
            "CLEANUP_RULE": rule,
            "OLDER_THAN": "1 hour",
            "SHA_OLDER_THAN": "90 days",
        })
        plan = self.root / "plan.tsv"
        result = subprocess.run([str(SCRIPT), "--plan", str(plan)], env=env, text=True, capture_output=True)
        return result, plan.read_text() if plan.exists() else ""


def planned(text):
    return {line.split("\t")[1] for line in text.splitlines() if line}


def successful(result):
    assert result.returncode == 0, result.stdout + result.stderr


def selection(root):
    fixture = Fixture(root)
    result, plan = fixture.run()
    successful(result)
    actual = planned(plan)
    expected = {fixture.d[name] for name in ("old-sha", "old-child", "old-untagged")}
    assert actual == expected, (actual, expected)
    for name in ("keep-index", "keep-child", "recent-sha", "recent-child", "young-untagged", "mixed", "mixed-child"):
        assert fixture.d[name] not in actual, name
    assert "versions=10 delete=3" in result.stdout, result.stdout
    assert "--method DELETE" not in (fixture.root / "gh.calls").read_text()


def second_page(root):
    fixture = Fixture(root)
    assert fixture.d["old-untagged"] in {row["name"] for row in fixture.pages[1]}
    result, plan = fixture.run()
    successful(result)
    assert fixture.d["old-untagged"] in planned(plan)


def duplicate_rows(root):
    fixture = Fixture(root)
    fixture.pages[1].append(copy.deepcopy(fixture.versions[6]))
    fixture.write_pages()
    result, plan = fixture.run()
    successful(result)
    expected = {fixture.d[name] for name in ("old-sha", "old-child", "old-untagged")}
    assert planned(plan) == expected
    assert "versions=10 delete=3" in result.stdout, result.stdout


def conflicting_duplicate(root):
    fixture = Fixture(root)
    row = copy.deepcopy(fixture.versions[6])
    row["name"] = "sha256:" + "f" * 64
    fixture.pages[1].append(row)
    fixture.write_pages()
    result, _ = fixture.run()
    assert result.returncode != 0, result.stdout + result.stderr
    assert "conflicting package version id" in result.stderr, result.stderr


def missing_leaf(root):
    fixture = Fixture(root)
    fixture.mark_missing("old-untagged")
    result, plan = fixture.run()
    successful(result)
    expected = {fixture.d[name] for name in ("old-sha", "old-child", "old-untagged")}
    assert planned(plan) == expected
    assert "treating the scheduled deletion as a leaf" in result.stderr, result.stderr


def missing_kept_child(root):
    fixture = Fixture(root)
    fixture.mark_missing("keep-child")
    result, _ = fixture.run()
    assert result.returncode != 0, result.stdout + result.stderr
    assert "referenced by a version that stays" in result.stderr, result.stderr


CASES = [
    ("selection with kept sha and multi-arch children", selection),
    ("second page", second_page),
    ("identical duplicate rows dedup", duplicate_rows),
    ("conflicting duplicate ids fail closed", conflicting_duplicate),
    ("missing manifest leaf", missing_leaf),
    ("missing manifest of kept child fails closed", missing_kept_child),
]


def main():
    passed = 0
    failed = 0
    with tempfile.TemporaryDirectory(prefix="ghcr-cleanup-self-test-") as temporary:
        for number, (name, case) in enumerate(CASES):
            try:
                case(Path(temporary) / str(number))
            except Exception as error:
                failed += 1
                print(f"FAIL {name}: {error}")
            else:
                passed += 1
                print(f"PASS {name}")
    print(f"{passed} passed; {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
