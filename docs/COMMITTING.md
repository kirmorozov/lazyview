# Committing and landing

How changes reach `main`. The git-keeper runs the landing pass; authors run their own branches and PRs.

## Authors: code changes

1. Commit on your own branch. Never commit on `main`.
2. Push the branch and open the PR as a draft (`gh pr create --draft`).
3. Tell the reviewer when the PR is open, so review can start early.
4. The guard reviews the patch. Its PASS is recorded for the head commit; a pure rebase can carry that PASS over.
5. Watch CI on the head sha (`gh pr checks --watch`) and fix failures until it is green. The path-selected checks for the diff must be green on that head before landing.
6. When CI is green and review is done, run `gh pr ready`, then tell the git-keeper.

A PR is landed only when it is ready; the keeper may mark a finished draft ready first.

## Git-keeper: landing

The landing pass (`tmp/lvs-land-ready.sh`) lands a ready PR whose base is `main` only when all of these hold:

- the gating checks on the exact head are green in their latest executed runs — a skipped or cancelled check-run is no evidence, neither red nor proof;
- every check required for the diff by `scripts/ci-cells.sh --required BASE HEAD` (the landing pass uses the path map on `origin/main`) has a successful check-run on that exact head, from the PR's ready run, a `ci:full` or `ci:selected` run, or a dispatch. A green full `workflow_dispatch` of `ci.yml` on the head is sufficient CI proof as a superset; it does not bypass the other gates (the path map: [development.md](development.md));
- the guard PASS is recorded for that head sha;
- no commit in the range has a co-author or AI trailer.

Rules for landing:

- Landing uses GitHub's squash merge (`gh pr merge --squash --match-head-commit`), not a fast-forward or the GitHub merge button. The squash commit is created on `main`; merge commits from the PR are flattened.
- A head does not have to be a fast-forward of `origin/main`. For a code PR behind `main`, the keeper checks a merge with `origin/main` and runs clippy on that combined tree before squash-merging; a conflict goes back to the author.
- PRs stacked on a branch that lands are retargeted to `main` first.
- The landed head branch is deleted on `origin`.
- CI on the exact head sha is the PR's verification. The combined-tree clippy check is additional when a behind-main head is landed; the keeper does not rebuild the full test suite locally.
- Documentation-only PRs select no code tests, but still need the guard PASS and their required checks to finish before landing.
- A skipped PR gets its reason from the landing log, sent to the author through lv-super.

## Dependabot

Dependabot PRs follow the same rules: green CI, then landed by the git-keeper. The keeper does not edit the bot's branches by hand.

## Commit messages

- Subject line in the form `area: what changed`, then a body that says why.
- No `Co-Authored-By` lines and no AI attribution, in commits or in PR bodies.
- Author commits use the owner's configured git identity; the landing pass creates the squash commit on `main`.

## Docs

Documentation changes follow the same flow as code. The doc-keeper owns `README.md` and `docs/`, except `docs/COMMITTING.md`, which the git-keeper owns.

## Releases

A release is an annotated tag `vX.Y.Z`; a pre-release is `vX.Y.Z-rc.N`. The git-keeper makes the tag on lv-super's word. The release PR bumps `version` in `Cargo.toml` and `Cargo.lock` to the tag's version. The release PR lands on `main` through the normal squash-merge flow; the tagged commit and the resulting `main` commit can have different SHAs.

For a full release, the release PR also bumps `version` and `appVersion` in `deploy/helm/lazyview/Chart.yaml` and updates the release image pins under `deploy/k8s` (the setup init container and service container in `deploy/k8s/base/deployment.yaml`) to that release's image tag. A pre-release leaves those published deployment pins alone; they are updated with the full release.

The version in `Cargo.toml` must equal the tag. On a `v*` tag, the `e2e` job runs `--version` in the built amd64 image and fails unless it reports `lazyview <tag without v>`, so a version mismatch prevents the release image from publishing.

A pre-release publishes only its own full version tag (and `sha-<short>`): it never moves `latest`. A full release publishes its version tags and moves `latest`; for a `0.x` release the major tag is not published, so `v0.2.0` produces `0.2.0`, `0.2`, `latest`, and `sha-<short>`.

`edge` is published for every push to `main` after the `lint`, `unit`, and end-to-end jobs pass, and also carries `sha-<short>`. Users pin a published version or a digest; `ghcr.io/kirmorozov/lazyview:edge` is a moving tag and must be pinned by digest, never by tag.
