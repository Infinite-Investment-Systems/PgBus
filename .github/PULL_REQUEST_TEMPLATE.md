## What and why

<!-- What does this change, and why is it needed? Link the issue: "Fixes #123". -->

## How it was tested

<!-- New or changed tests, and anything checked by hand. -->

## Checklist

- [ ] `python -m pytest tests -q` passes against a real PostgreSQL
- [ ] `ruff check .`, `ruff format --check .` and `mypy` pass
- [ ] Tests cover the change (a bug fix has a test that fails without it)
- [ ] Documentation updated (README, `docs/`), and `docs/GUARANTEES.md` still holds
- [ ] `CHANGELOG.md` has an entry under `[Unreleased]` if users will notice the change
- [ ] Schema changes come with a migration and a `docs/MIGRATION.md` entry (or there are none)
