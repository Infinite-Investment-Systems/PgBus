# Security policy

## Supported versions

| Version | Supported |
|---|---|
| 0.1.x | Yes, the latest release |
| 1.0.0 pre-releases | No |

## Reporting a vulnerability

Please do not open a public issue, discussion or pull request for a security problem.

Report it privately through GitHub: on the repository page, open **Security**, then **Report a vulnerability** (this creates a private security advisory visible only to you and the maintainers). Include what you found, the affected versions, and steps or code to reproduce it.

We aim to acknowledge a report within five working days and to agree on a disclosure timeline with you. Fixes are released as a new version and announced through a GitHub security advisory, crediting the reporter unless they prefer otherwise.

## Trust model

PgBus has no server of its own and no authentication layer: **the database is the trust boundary**. Anyone who can connect with the privileges PgBus uses can do whatever those privileges allow. Keep that role's credentials as secret as any other database credentials, and grant other roles only what they need.

What the tables can influence:

- **`pgbus.registration.handler_function` names the code that hosts run.** For each message, a host imports the dotted path stored in that column and calls it. **Anyone who can write to `pgbus.registration` can run any importable code in every host process**, with that process's privileges and credentials. Restrict `INSERT`, `UPDATE` and `DELETE` on that table to the role that deploys your handlers; producers and ordinary application roles need only `SELECT`:
  ```sql
  REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON pgbus.registration FROM PUBLIC, my_app_role;
  GRANT SELECT ON pgbus.registration TO my_app_role;
  ```
  `PgBusHost.register()` writes to the table, so call it from a deployment step that uses the privileged role rather than from every host. The owner of the table and superusers can always write to it, so do not run producers or hosts as the owner.
- **Someone who can write to `pgbus.message` or `pgbus.dead_letter` can make handlers run with payloads of their choosing**, for any registered type (dead letters once they are requeued). Handlers must treat payloads as untrusted input: validate them, and never `eval`, unpickle or import anything they contain.
- **Payloads are stored in plain text** in `pgbus.message`, `pgbus.dead_letter` and, when `keep_log` is on, `pgbus.message_log`. Do not put secrets in them, or encrypt them in the application. PgBus logs payloads at `DEBUG` level only, but a handler's exception text is stored in `error` and logged, so keep secrets out of exceptions too.
- **Notifications** carry at most the key of a message. A role that can `LISTEN` learns only that a queue received something.
- **Sub-process handlers** receive the message and the host settings from their parent process through `multiprocessing`, which uses pickle between processes of the same user on the same machine. The child also loads a `.env` file, if there is one in the directory of the installed package or above it, without overriding variables that are already set.

If you find a way to make PgBus execute code, read data, or bypass these limits beyond what the database role already allows, that is a vulnerability: please report it as described above.
