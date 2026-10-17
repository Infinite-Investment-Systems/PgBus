---
name: Bug report
about: Something in PgBus does not work as documented
title: ""
labels: bug
assignees: ""
---

<!-- Security problems: do not open an issue. Report them privately as described in SECURITY.md. -->

**What happened**
A clear description of the problem, including the full traceback or log lines if there are any (remove payloads and credentials).

**What you expected**
What should have happened instead, ideally with a link to the documentation that says so.

**How to reproduce**
The smallest code that shows the problem: the handler, how it is registered, the `HostSettings`, and what is sent.

```python
```

**Environment**
- PgBus version (`python -c "import pgbus; print(pgbus.__version__)"`):
- Python version and OS:
- PostgreSQL version, and any pooler in between (PgBouncer mode):
- Execution mode (transactional, leased, sub-process isolation):
- `notify_mode`:

**Anything else**
How often it happens, whether several hosts are involved, recent restarts or failovers, and so on.
