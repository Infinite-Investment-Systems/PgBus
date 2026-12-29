# Contributing to PgBus

Thanks for your interest. Bug reports, documentation fixes and pull requests are all welcome. For anything larger than a small fix, please open an issue first so we can agree on the approach before you spend time on it.

By taking part you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md). Security problems go through a private advisory, not an issue: see [SECURITY.md](SECURITY.md).

## Development setup

You need Python 3.10 or later and a PostgreSQL server (13 or later; CI uses 16) where you may create databases.

```bash
git clone https://github.com/Infinite-Investment-Systems/PgBus.git
cd PgBus
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
python -m pip install -e ".[dev]"
```

### A database for the tests

The quickest way is a throwaway container:

```bash
docker run -d --name pgbus-test -p 5432:5432 -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=pgbus_test postgres:16
```

Then point the suite at it, either in the environment or in a `.env` file at the repository root (it is git-ignored):

```bash
export POSTGRES_URL=postgresql://postgres:postgres@localhost:5432/pgbus_test
```

A local PostgreSQL works just as well. Use a database you do not care about: the suite creates or migrates the `pgbus` schema there, creates a test-only table `public.pgbus_test_side_effect`, and creates and drops scratch databases named `pgbus_test_*` (the schema tests are skipped if the role cannot create databases). Each test uses uniquely named queues and deletes its rows afterwards.

## Running the checks

```bash
python -m pytest tests -q          # the integration suite, about three minutes
ruff check .                       # lint
ruff format --check .              # formatting (run `ruff format .` to fix)
mypy                               # strict type check of the pgbus package
```

Without `POSTGRES_URL` only the tests marked `no_database` run; everything else is reported as skipped. CI runs all of the above on Python 3.10 to 3.13 against PostgreSQL 16, runs the database-free tests on Windows, and builds and checks the distributions.

## Coding standards

- **Style** is whatever `ruff format` produces, with a line length of 120. `ruff check` must pass.
- **Types**: the `pgbus` package is checked with `mypy --strict`. Annotate every new function. Where a library has no type information (asyncpg), keep `Any` at the boundary; if you need a `# type: ignore[code]`, name the error code and say why on the same line.
- **Tests**: every behaviour change or bug fix comes with a test that fails without it. Tests run against a real PostgreSQL; do not mock the database. Mark a test `@pytest.mark.no_database` only if it really needs no database, so it also runs on the Windows CI job.
- **Compatibility**: Python 3.10 is the minimum, so no syntax or standard-library features newer than that. Changes to the database schema need a migration and an entry in [docs/MIGRATION.md](docs/MIGRATION.md).
- **Documentation**: update the README or the guides in `docs/` when you change what users see. Delivery semantics live in [docs/GUARANTEES.md](docs/GUARANTEES.md) and must stay true.
- **Logging**: INFO is for lifecycle events, never for each message; never log payloads.
- **Changelog**: add a line under `[Unreleased]` in [CHANGELOG.md](CHANGELOG.md) for anything a user would notice.

## Commit messages

- A short subject line in the imperative mood, without a trailing period, about 70 characters at most: "Release the lease when a host stops", not "Released lease" or "fix".
- A blank line, then a body that explains why the change is needed and anything a reviewer would not see from the diff. Wrap it at about 72 characters.
- One logical change per commit. Keep refactoring separate from behaviour changes so each can be reviewed on its own.
- Reference issues in the body ("Fixes #123") rather than the subject.

## Pull requests

- Branch from `main` and keep the branch focused on one topic.
- Fill in the pull request template: what changed, why, and how you tested it.
- CI must be green. If a test is flaky, say so in the pull request rather than re-running until it passes.
- A maintainer reviews every pull request. Expect questions about correctness under concurrency, transactions and failure (what happens if the host dies here, if the connection drops, if two workers race). Reviews aim for a first response within a week.
- Address review comments with new commits; the branch is squashed or rebased when merged, at the maintainer's choice.
- By submitting a pull request you agree that your contribution is licensed under the [MIT License](LICENSE) of the project.
