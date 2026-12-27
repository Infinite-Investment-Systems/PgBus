# Releasing PgBus

Releases are published to PyPI by `.github/workflows/release.yml` when a GitHub release is published. The workflow uses PyPI [trusted publishing](https://docs.pypi.org/trusted-publishers/): GitHub Actions proves its identity to PyPI with a short-lived OIDC token, so no PyPI API token is stored anywhere.

## Every release

1. **Pick the version.** PgBus follows [Semantic Versioning](https://semver.org/) and writes versions in [PEP 440](https://peps.python.org/pep-0440/) form, for example `0.1.1` or `1.0.0rc1`. A 0.1.x release holds bug fixes only.
2. **Bump it** in `infsystems/pgbus/__init__.py` (`__version__`). It is the only place the version lives: `pyproject.toml` reads it at build time.
3. **Update `CHANGELOG.md`.** Move the entries under `[Unreleased]` into a new `## [<version>] - <YYYY-MM-DD>` section, mark breaking changes, and update the comparison links at the bottom.
4. **Open a pull request** with those two changes and merge it once CI is green. CI builds the sdist and wheel, runs `twine check`, and installs the wheel and imports it, so packaging problems show up here and not during the release.
5. **Tag the merge commit** on the release branch, with a `v` prefix:
   ```bash
   git tag -a v0.1.1 -m "PgBus 0.1.1" <merge commit>
   git push origin v0.1.1
   ```
6. **Publish a GitHub release** for the tag (Releases, Draft a new release, choose the tag). Paste the changelog section as the notes, and tick "Set as a pre-release" for `a`, `b` and `rc` versions.
7. **Approve the deployment** if the `pypi` environment requires a reviewer. The workflow then:
   - checks that the tag is exactly `v` + `infsystems.pgbus.__version__` and stops otherwise;
   - builds the sdist and wheel with `python -m build` and runs `twine check --strict`;
   - publishes them with `pypa/gh-action-pypi-publish` (which also uploads attestations).
8. **Check the result** on <https://pypi.org/project/pgbus/> and with `pip install pgbus==<version>` in a fresh virtualenv.

If the workflow fails before publishing, fix the problem, delete the release and the tag, and start again from step 4. A version that reached PyPI can never be uploaded again, even after it is deleted: release the fix as the next version.

## One-time setup

### PyPI trusted publisher

Done once by a maintainer of the PyPI project (or, before the first release, by whoever will own it):

1. Sign in to PyPI and open **Your account, Publishing** (before the first release: **Add a new pending publisher**; afterwards: the project's **Manage, Publishing** page).
2. Add a GitHub publisher with:
   - PyPI project name: `pgbus`
   - Owner: `Infinite-Investment-Systems`
   - Repository name: `PgBus`
   - Workflow name: `release.yml`
   - Environment name: `pypi`
3. Save. A pending publisher becomes a normal one when the first release is uploaded through it. It does not reserve the name: until that first upload, anyone can still register a project called `pgbus`.

Test the setup without touching the real index by pointing a copy of the workflow at TestPyPI (`repository-url: https://test.pypi.org/legacy/` on the publish step, with a matching trusted publisher on test.pypi.org).

### GitHub environment

In the repository settings, under **Environments**, create an environment named `pypi`. Recommended protection rules: required reviewers (so a release needs a second person's approval before it reaches PyPI) and deployment restricted to tags matching `v*`.

## Name availability

The distribution name `pgbus` was checked on 2026-10-17: `https://pypi.org/pypi/pgbus/json` returned 404, so no project of that name existed on PyPI then. Check again just before the first release; as noted above, a pending trusted publisher does not reserve the name.
