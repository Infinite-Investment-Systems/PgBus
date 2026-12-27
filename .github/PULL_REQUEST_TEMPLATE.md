## What and why

<!-- What does this change, and why is it needed? Link the issue: "Fixes #123". -->

## How it was tested

<!-- New or changed tests, and anything checked by hand. -->

## Checklist

- [ ] `python -m pytest tests -q` passes against a real PostgreSQL
- [ ] `ruff check .` passes
- [ ] Tests cover the change (a bug fix has a test that fails without it)
- [ ] Documentation updated (README, `docs/`)
- [ ] `CHANGELOG.md` has an entry under `[Unreleased]` if users will notice the change
- [ ] No breaking change to the public API, import paths, settings, `setup.sql` or dispatch (`tests/test_compat.py` pins the 0.1.0 surface)
