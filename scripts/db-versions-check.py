#!/usr/bin/env python3
"""The database and service images of the compose files, compared with what is released.

Reads every `image:` line of a compose file and answers, per family and per major line:

  patch      a newer GA build exists on a line we pin (we pin mariadb 11.4.13, 11.4.14 is out)
  line       a GA line newer than our newest pinned line exists (nothing in the matrix tests it)
  gone-ga    a pinned pre-release has its plain version published now (13.2.1-rc -> 13.2.1 GA):
             under the matrix rule that leg stops being advisory and becomes blocking
  stale-pin  a digest pin is no longer the digest of its own tag: the tag was rebuilt, so CI runs an
             older revision of the image than the tag it names (the pin is behind, not the version)
  queued     a newer tag exists on the registry but the vendor has published no release notes for it:
             it is a pre-release (Percona ships 8.4.13-13 to Docker weeks before the notes exist), so
             the matrix must NOT pin it as a blocking leg. Information, never a finding.
  rc         a newer pre-release exists on the line we already track as advisory
  unverified the registry or the vendor did not answer, so that pin was not compared

Read-only: anonymous registry tokens and public release notes, no pulls, no writes.

Exit code: 1 when something is in `patch`, `line`, `gone-ga` or `stale-pin` — the cases with a fix to
make; `queued`, `rc` and `unverified` are information and leave it at 0. If nothing at all could be
read, the exit code is 1 as well: a check that read nothing must not look like a check that passed.
.github/workflows/db-versions.yml turns exit 1 into one tracking issue, so a new GA release cannot
sit unnoticed until somebody happens to look at the matrix.

  scripts/db-versions-check.py                        # the CI matrix, markdown on stdout
  scripts/db-versions-check.py --format text          # one line per pin, for a log

How a registry is read, and why not from the tag list alone. The tag list is the cheap source and the
primary one, but Docker Hub answers a deep walk of a big repository (library/postgres has thousands
of tags) with 403 and the list comes sorted by update time rather than by version, so only the first
--pages pages are read. When the list covers the pin's own tag, the answer comes from it; otherwise
the script asks the registry for the specific tags that would be a newer patch. The digest of a
candidate is then compared with the digest of the pin, because registries tag the same build under
several names: library/mysql publishes 9.7.4 and 9.7.4.1 at one manifest, percona-server 9.7.2-3 and
9.7.2-3.1 likewise, and a rebuild is not a newer server.

The matrix rule this reports against (docs/server-setup.md "Supported servers"): every supported major
line of every family — the oldest included, plus the latest GA — is blocking, and only published
pre-releases are advisory. A blocking leg is never softened to advisory to make CI green; that
decision belongs to lv-super, not to this script. The same rule is why `queued` is not a finding: a
vendor artifact without release notes is a pre-release, and pre-releases do not get blocking legs.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

USER_AGENT = "lazyview-db-versions-check (https://github.com/kirmorozov/lazyview)"
OFFICIAL = "registry-1.docker.io"
# A tag is a dotted version, an optional build revision (Percona's -12, PXC's -12.1), and an optional
# pre-release marker. Everything else the registries publish (11.4.5-noble, 17.6-bookworm, latest,
# edge, sha-*) is not a version to compare, so it is skipped rather than guessed at.
TAG_RE = re.compile(
    r"^(?P<core>\d+(?:\.\d+){1,3})(?:-(?P<rev>\d+(?:\.\d+)?))?"
    r"(?:[-._]?(?P<pre>rc|beta|alpha|preview|dev|git|snapshot)[._-]?[0-9]*)?$",
    re.I,
)
INDEX_ACCEPT = ",".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
# How far the tag probes go when the tag list does not cover a pin: 12 patch releases ahead is far
# beyond any family's lag, and two empty patch releases in a row end the walk.
PROBE_STEPS = 12
PROBE_REVS = 3
# Where a family says which versions it has actually released. Registries publish pre-release builds
# under plain tags (Percona ships 8.4.13-13 weeks before the notes), so a tag alone does not prove a
# GA release; the vendor's own release notes do. None = that family names its pre-releases in the tag
# (-rc, beta), so the registry answer is enough. dev.mysql.com answers a generic User-Agent with 403.
EVIDENCE = {
    "library/mysql": ("https://dev.mysql.com/doc/relnotes/mysql/{line}/en/news-{dashed}.html",
                      "curl/8.5.0"),
    "percona/percona-server": ("https://docs.percona.com/percona-server/{line}/release-notes/"
                               "{version}.md", USER_AGENT),
    "percona/percona-xtradb-cluster": ("https://docs.percona.com/percona-xtradb-cluster/{line}/"
                                       "release-notes/{version}.md", USER_AGENT),
}
# PXC's image revision (8.4.11-12.1) is not part of the release the notes are written for (8.4.11-12).
EVIDENCE_DROPS_IMAGE_REVISION = {"percona/percona-xtradb-cluster"}
# A finding is actionable unless it is here.
INFORMATION = {"queued", "rc", "unverified"}
LABEL = {
    "patch": "newer release on the pinned line",
    "line": "GA line not pinned",
    "gone-ga": "pinned pre-release went GA",
    "stale-pin": "digest pin behind its tag",
    "queued": "on the registry, no release notes yet (pre-release)",
    "rc": "newer pre-release on the advisory line",
    "unverified": "not verified",
}
ORDER = {k: i for i, k in enumerate(["patch", "line", "gone-ga", "stale-pin", "queued", "rc",
                                     "unverified"])}


def fetch(url, headers=None, want_body=True, ua=USER_AGENT):
    """GET, with the backoff a public registry needs: an anonymous burst gets a stray 502 or 429.

    404 (and 401/403) are answers, so they come back at once; everything else is retried with a short
    backoff, honouring Retry-After when the registry sends one.
    """
    last = None
    for attempt in range(4):
        head = {"User-Agent": ua}
        head.update(headers or {})
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=head), timeout=60) as r:
                return r.headers, (r.read() if want_body else None)
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403, 404):  # a definite answer: retrying will not change it
                raise
            last = exc
            after = exc.headers.get("Retry-After") if exc.headers else None
        except Exception as exc:  # noqa: BLE001 - the caller reports it; a registry is remote
            last = exc
            after = None
        if attempt < 3:
            time.sleep(min(float(after) if after and str(after).isdigit() else 2.0 * (attempt + 1),
                           20.0))
    raise last  # the last transient: the caller reports the pin as unverified, not as behind


class Registry:
    """The registry and vendor calls one run needs, cached: a token or a tag list costs a request."""

    def __init__(self, pages):
        self.pages = pages
        self.tokens = {}
        self.digests = {}
        self.tags = {}
        self.notes = {}
        self.errors = {}

    def _token(self, registry, repo):
        key = (registry, repo)
        if key not in self.tokens:
            if registry == "ghcr.io":
                url = f"https://ghcr.io/token?scope=repository:{repo}:pull"
            elif registry == "quay.io":
                url = f"https://quay.io/v1/auth?service=quay.io&scope=repository:{repo}:pull"
            else:
                url = ("https://auth.docker.io/token?service=registry.docker.io"
                       f"&scope=repository:{repo}:pull")
            try:
                _, body = fetch(url)
                self.tokens[key] = json.loads(body)["token"]
            except Exception as exc:  # noqa: BLE001
                self.errors[key] = f"token: {exc}"
                self.tokens[key] = None
        return self.tokens[key]

    def tag_list(self, registry, repo):
        """The newest tags of a repository, or None when the registry would not answer."""
        key = (registry, repo)
        if key not in self.tags:
            out = None
            try:
                if registry == OFFICIAL:  # the Hub API sorts by update time and pages at 100
                    out, url = [], (f"https://hub.docker.com/v2/repositories/{repo}/tags"
                                    "?page_size=100&ordering=last_updated")
                    for _ in range(self.pages):
                        if not url:
                            break
                        _, body = fetch(url)
                        data = json.loads(body)
                        out += [t["name"] for t in data.get("results", [])]
                        url = data.get("next")
                else:
                    _, body = fetch(f"https://{registry}/v2/{repo}/tags/list",
                                    {"Authorization": f"Bearer {self._token(registry, repo)}"})
                    out = json.loads(body).get("tags") or []
            except Exception as exc:  # noqa: BLE001 - reported on the row, the run goes on
                self.errors[key] = f"tags: {exc}"
            self.tags[key] = out
        return self.tags[key]

    def digest(self, registry, repo, ref):
        """The digest a tag or a digest points at now; None when it is gone or the registry refused."""
        key = (registry, repo, ref)
        if key not in self.digests:
            got = "error"
            try:
                headers, _ = fetch(
                    f"https://{registry}/v2/{repo}/manifests/{urllib.parse.quote(ref, safe='')}",
                    {"Authorization": f"Bearer {self._token(registry, repo)}",
                     "Accept": INDEX_ACCEPT}, want_body=False)
                got = headers.get("Docker-Content-Digest")
            except urllib.error.HTTPError as exc:
                got = None if exc.code == 404 else "error"  # 404 is the only real "not there"
                if exc.code != 404:
                    self.errors[(registry, repo)] = f"manifest {ref}: {exc}"
            except Exception as exc:  # noqa: BLE001
                got = "error"
                self.errors[(registry, repo)] = f"manifest {ref}: {exc}"
            self.digests[key] = got
        return self.digests[key]

    def released(self, repo, tag):
        """True when the vendor's release notes name this version, None when it could not be read."""
        entry = EVIDENCE.get(repo)
        if entry is None:
            return True  # this family marks its pre-releases in the tag, the registry is enough
        template, ua = entry
        text = tag
        if repo in EVIDENCE_DROPS_IMAGE_REVISION and "-" in text:  # PXC 8.4.11-12.1 -> 8.4.11-12
            head, _, rev = text.partition("-")
            text = f"{head}-{rev.split('.')[0]}"
        key = (repo, text)
        if key not in self.notes:
            head = text.split("-")[0]
            url = template.format(line=".".join(head.split(".")[:2]), version=text,
                                  dashed=text.replace(".", "-"))
            try:
                fetch(url, want_body=False, ua=ua)
                self.notes[key] = True
            except urllib.error.HTTPError as exc:
                self.notes[key] = False if exc.code == 404 else None
            except Exception:  # noqa: BLE001 - an unreachable vendor is not a finding
                self.notes[key] = None
        return self.notes[key]


def exists(reg, registry, repo, ref):
    """True only when the registry says this tag or digest is there (429 and 5xx are not answers)."""
    return reg.digest(registry, repo, ref) not in (None, "error")


def parse_tag(tag):
    """(version tuple, revision, pre-release marker) for a tag, or None when it is not a version."""
    m = TAG_RE.match(tag.split("+")[0])
    if not m:
        return None
    parts = [int(x) for x in m.group("core").split(".")]
    while len(parts) < 3:
        parts.append(0)
    pre = m.group("pre")
    return tuple(parts), m.group("rev"), pre.lower() if pre else None


def core_text(tag):
    """The version part of a tag, without its revision or pre-release marker (19rc2 -> 19)."""
    m = TAG_RE.match(tag.split("+")[0])
    return m.group("core") if m else ""


def split_ref(ref):
    """(registry, repo, tag, digest) of a compose image reference."""
    first = ref.split("/")[0]
    host = first.split(":")[0]
    registry, rest = (host, ref.split("/", 1)[1]) if "." in host or host == "localhost" \
        else (OFFICIAL, ref)
    digest = None
    if "@" in rest:
        rest, digest = rest.split("@", 1)
    if registry == OFFICIAL and "/" not in rest.split(":")[0]:
        rest = "library/" + rest
    name, tag = rest.rsplit(":", 1) if ":" in rest else (rest, "latest")
    return registry, name, tag, digest


def load_pins(paths):
    """Every versioned image reference of the compose files, in file order, without duplicates."""
    pins, seen = [], set()
    line_re = re.compile(r"^\s*image:\s*(\S+)(?:\s+#.*)?$")
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                m = line_re.match(line)
                if not m:
                    continue
                ref = m.group(1)
                if ref.startswith("${") or (path, ref) in seen:
                    continue
                seen.add((path, ref))
                registry, repo, tag, digest = split_ref(ref)
                parsed = parse_tag(tag)
                if parsed is None:  # latest, edge, a build arg: nothing to compare
                    continue
                pins.append({"file": path, "ref": ref, "registry": registry, "repo": repo,
                             "tag": tag, "digest": digest, "version": parsed[0],
                             "rev": parsed[1], "pre": parsed[2]})
    return pins


def rev_of(rev):
    """The revision as a sortable key: Percona's -12 and PXC's -12.1 both fit."""
    if not rev:
        return (0,)
    return tuple(int(x) for x in rev.split("."))


def published(reg, pin):
    """(version, revision, pre, tag) for every versioned tag of the pin's repository, or None."""
    raw = reg.tag_list(pin["registry"], pin["repo"])
    if raw is None:
        return None
    out = []
    for tag in raw:
        got = parse_tag(tag)
        if got:
            out.append((got[0], rev_of(got[1]), got[2], tag))
    return out


def probe_candidates(reg, pin):
    """Ask the registry for the tags that would be a newer patch, one by one (the tag list failed)."""
    line, base, rev = pin["version"], pin["version"], rev_of(pin["rev"])
    out = []
    for step in range(1, PROBE_STEPS + 1):
        version = (line[0], line[1], base[2] + step)
        forms = ["{}.{}.{}".format(*version)]
        if rev[0]:
            forms += [f"{forms[0]}-{rev[0] + d}" for d in range(0, PROBE_REVS + step)]
        hit = False
        for form in forms:
            got = parse_tag(form)
            if got and exists(reg, pin["registry"], pin["repo"], form):
                out.append((got[0], rev_of(got[1]), got[2], form))
                hit = True
        if not hit and step > 2:  # two patch releases with nothing published: the line stopped here
            break
    return out


def newer_build(reg, pin, from_list):
    """The newest confirmed GA build of the pin's line, or None when the pin already is it.

    Returns (tag, kind): kind is "patch" when the vendor's release notes name it and "queued" when
    they do not, which is how a vendor's early Docker push stays out of the blocking matrix.
    """
    line, mine = pin["version"][:2], (pin["version"], rev_of(pin["rev"]))
    covered = from_list is not None and any(t == pin["tag"] for _, _, _, t in from_list)
    candidates = []
    if covered:
        candidates += [c for c in from_list if c[2] is None and c[0][:2] == line
                       and (c[0], c[1]) > mine]
    else:
        candidates += probe_candidates(reg, pin)
    mine_digest = reg.digest(pin["registry"], pin["repo"], pin["digest"] or pin["tag"])
    if mine_digest == "error":
        mine_digest = None  # unknown: compare nothing rather than compare an error string
    best = None
    for version, rev, pre, tag in candidates:
        if pre is not None or (version, rev) <= mine:
            continue
        got = reg.digest(pin["registry"], pin["repo"], tag)
        if got is None or got == "error":
            continue  # gone, or the registry refused: no evidence, no finding
        if mine_digest and got == mine_digest:
            continue  # the same build under another tag (mysql 9.7.4 / 9.7.4.1)
        if not reg.released(pin["repo"], tag):
            kind = "queued"
        else:
            kind = "patch"
        if best is None or (version, rev) > best[0]:
            best = ((version, rev), tag, kind)
    return (best[1], best[2]) if best else None


def check(pins, pages):
    """Compares every pin with its registry and its vendor. Returns (findings, rows)."""
    reg = Registry(pages)
    findings, rows = [], []
    for pin in pins:
        key = (pin["registry"], pin["repo"])
        listed = published(reg, pin)
        partial = listed is None
        notes = []

        if pin["pre"] is not None:
            # A pinned pre-release: has its plain version arrived, and is it still the newest marker?
            plain = [t for v, r, pre, t in (listed or [])
                     if pre is None and v == pin["version"] and r == (0,)]
            if not plain:
                candidate = core_text(pin["tag"])  # 13.2.1-rc -> 13.2.1: the tag to ask the vendor about
                if candidate and exists(reg, pin["registry"], pin["repo"], candidate):
                    plain = [candidate]
            if plain and reg.released(pin["repo"], plain[0]):
                findings.append(("gone-ga", pin["ref"],
                                 f"{pin['tag']} is released now ({plain[0]}): under the matrix rule "
                                 f"this leg stops being advisory and becomes blocking"))
                notes.append(f"GA arrived: {plain[0]}")
            else:
                ahead = [(v, r, t) for v, r, pre, t in (listed or [])
                         if pre is not None and v[:2] == pin["version"][:2]
                         and (v, r) > (pin["version"], rev_of(pin["rev"]))]
                if ahead:
                    top = max(ahead, key=lambda x: (x[0], x[1]))
                    findings.append(("rc", pin["ref"], f"a newer pre-release is published: {top[2]}"))
                    notes.append(f"newer pre-release: {top[2]}")
                elif partial:
                    findings.append(("unverified", pin["ref"],
                                     f"nothing was read for {pin['repo']}: "
                                     f"{reg.errors.get(key, 'the registry did not answer')}"))
                else:
                    notes.append("current")
        else:
            got = newer_build(reg, pin, listed)
            if got:
                tag, kind = got
                if kind == "patch":
                    findings.append(("patch", pin["ref"],
                                     f"a newer release is out on this line: {tag}"))
                    notes.append(f"newer release: {tag}")
                else:
                    findings.append(("queued", pin["ref"],
                                     f"{tag} is on the registry but the vendor has published no "
                                     f"release notes for it: a pre-release, so no blocking leg"))
                    notes.append(f"ahead, unannounced: {tag}")
            elif partial:
                findings.append(("unverified", pin["ref"],
                                 f"nothing was read for {pin['repo']}: "
                                 f"{reg.errors.get(key, 'the registry did not answer')}"))
            else:
                notes.append("current")

        # A digest pin must still be the digest its own tag points at; a tag pin must still exist.
        # The tag list already proves existence for a tag-only pin it covers, so the manifest call is
        # made only when it is needed: a digest pin, or a tag the list did not reach.
        covered = listed is not None and any(t == pin["tag"] for _, _, _, t in listed)
        if pin["digest"] or not covered:
            current = reg.digest(pin["registry"], pin["repo"], pin["tag"])
        else:
            current = "in the tag list"
        if current == "error":
            notes.append(f"pin not verified ({reg.errors.get(key, 'the registry did not answer')})")
        elif current is None:
            findings.append(("stale-pin", pin["ref"],
                             f"{pin['tag']} does not exist on the registry any more: CI cannot pull "
                             f"{pin['ref']}"))
            notes.append("pin does not resolve")
        elif pin["digest"] and current != pin["digest"]:
            findings.append(("stale-pin", pin["ref"],
                             f"the pin is not what {pin['tag']} points at now ({current}): the tag "
                             f"was rebuilt, CI runs the older revision"))
            notes.append("pin behind its own tag")
        rows.append((pin, ", ".join(notes) or "current", ""))

    # A GA line above every line we pin: the family moved on and nothing in the matrix tests it. One
    # report per family; a line we track as a pre-release counts as pinned (gone-ga covers it), and a
    # moving alias tag (percona-server publishes "84") is not a release.
    for (registry, repo), lines in _families(pins).items():
        listed = published_by_repo(reg, pins, registry, repo)
        if not listed:
            continue
        top = max(lines)
        ahead = [(v, r, t) for v, r, pre, t in listed
                 if pre is None and "." in core_text(t) and v[:2] > top]
        if ahead:
            # Name the release, not its image rebuild: at the top version, the shortest tag is the
            # canonical one (percona tags 9.7.2-3 and 9.7.2-3.1 at the same build).
            top_core = max(x[0][:3] for x in ahead)
            newest = min((x for x in ahead if x[0][:3] == top_core), key=lambda x: (len(x[2]), x[2]))
            findings.append(("line", f"{_short(repo)}:{newest[2]}",
                             f"the {_short(repo)} family has a GA line {newest[0][0]}.{newest[0][1]} "
                             f"({newest[2]}) and nothing in the matrix pins it"))
    return findings, rows


def _families(pins):
    out = {}
    for pin in pins:
        out.setdefault((pin["registry"], pin["repo"]), []).append(pin["version"][:2])
    return out


def published_by_repo(reg, pins, registry, repo):
    for pin in pins:
        if pin["registry"] == registry and pin["repo"] == repo:
            return published(reg, pin)
    return None


def _short(repo):
    return repo.split("/")[-1]


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--compose", action="append", default=None,
                    help="compose file to read (default: the CI matrix)")
    ap.add_argument("--format", choices=("markdown", "text"), default="markdown")
    ap.add_argument("--pages", type=int, default=4,
                    help="pages of 100 tags to read from each Docker Hub repository (default 4)")
    args = ap.parse_args()
    paths = args.compose or ["docker-compose.test.yml"]

    pins = load_pins(paths)
    if not pins:
        print(f"no versioned image: lines in {', '.join(paths)}", file=sys.stderr)
        return 1
    findings, rows = check(pins, args.pages)
    actionable = [f for f in findings if f[0] not in INFORMATION]
    if all(note == "unverified" for _, note, _ in rows):
        actionable.append(("nothing", "-", "the check read nothing from any registry"))

    if args.format == "markdown":
        print("# database/image versions behind")
        print()
        print(f"{len(pins)} pinned images in {', '.join(paths)}: {len(actionable)} to act on, "
              f"{len(findings) - len(actionable)} for information.")
        if findings:
            print()
            for kind, ref, detail in sorted(findings, key=lambda f: (ORDER[f[0]], f[1])):
                print(f"* **{LABEL[kind]}** `{ref}` — {detail}")
        print()
        print("| image | file | status |")
        print("|---|---|---|")
        for pin, note, detail in rows:
            print(f"| `{pin['ref']}` | {pin['file']} | {note}{(' — ' + detail) if detail else ''} |")
        print()
        print("A newer tag the vendor has not announced is listed as information only: pre-releases "
              "get an advisory leg, never a blocking one (docs/server-setup.md \"Supported servers\"). "
              "Promoting a line that went GA, and anything that would soften a blocking leg, is "
              "lv-super's call.")
    else:
        for pin, note, detail in rows:
            print(f"{pin['ref']:<95} {note}{(' ' + detail) if detail else ''}")
        print()
        for kind, ref, detail in sorted(findings, key=lambda f: (ORDER[f[0]], f[1])):
            print(f"{LABEL[kind]}: {ref}: {detail}")
        print(f"{len(pins)} images, {len(actionable)} to act on")
    return 1 if actionable else 0


if __name__ == "__main__":
    sys.exit(main())
