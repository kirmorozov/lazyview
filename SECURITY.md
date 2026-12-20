# Security Policy

## Supported versions

| version | supported |
|---|---|
| the latest release | yes |
| `edge` (the build of every push to `main`) | yes |
| older releases | no — reproduce on a supported version first |

`edge` is where fixes land first; a report is usually reproducible there even when it also
affects the latest release.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: open the
[Security tab](https://github.com/kirmorozov/lazyview/security) and choose
**Report a vulnerability** — or go straight to
[the form](https://github.com/kirmorozov/lazyview/security/advisories/new). The report is
visible only to you and to the repository's maintainers; nothing is public until you and they
agree it should be.

What helps a report be actionable: the version (a release tag, or the `edge`/`sha-<commit>`
build), a minimal reproduction — a schema, a view definition, the statements that trigger it —
and what you think the impact is (privilege boundary, wire, memory, availability).

Please do not open a public issue, PR or discussion for an unpatched vulnerability.

## What to expect

* An answer in the advisory: the private advisory thread is the one channel.
* A fix in the next release.
* The fix listed in that release's notes — the GitHub Release body, and for anything an operator
  must act on, [docs/upgrading.md](docs/upgrading.md).

No response or fix time is promised. For a plain bug (not a security issue), open a normal
[issue](https://github.com/kirmorozov/lazyview/issues) instead.
