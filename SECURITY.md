# Security policy

## Supported versions

| Version | Supported |
|---|---|
| 1.0.x pre-releases (1.0.0a1 and later) | Yes, until 1.0.0 is released |
| 0.x (internal releases, `infsystems.pgbus`) | No |

Once 1.0.0 is out, security fixes go to the latest minor release of the current major version.

## Reporting a vulnerability

Please do not open a public issue, discussion or pull request for a security problem.

Report it privately through GitHub: on the repository page, open **Security**, then **Report a vulnerability** (this creates a private security advisory visible only to you and the maintainers). Include what you found, the affected versions, and steps or code to reproduce it.

We aim to acknowledge a report within five working days and to agree on a disclosure timeline with you. Fixes are released as a new version and announced through a GitHub security advisory, crediting the reporter unless they prefer otherwise.

## Trust model

PgBus has no server of its own and no authentication layer: **the database is the trust boundary**. Anyone who can connect with the privileges PgBus uses can do whatever those privileges allow. Keep that role's credentials as secret as any other database credentials, and grant other roles only what they need.

What the tables can and cannot influence:

- **Code runs only from the host's own registry.** Handlers are registered in Python code (`host.register(...)`, `@registry.handler(...)`). `pgbus.registration` holds routing metadata only (queue, message type, topic, active flag, duplicate prevention, logging and retry settings); it has no column naming a function, and no value read from the database is ever imported or executed. A message whose type has no handler in the host is dead-lettered.
- **Someone who can write to `pgbus.registration` can pause and reroute, not execute.** They can deactivate registrations (messages wait), subscribe queues to topics (publishes fan out to them), change retry, logging and duplicate-prevention settings, or delete registrations (sends fail with `RegistrationNotFound`). That is a denial-of-service and data-routing risk, not code execution.
- **Someone who can write to `pgbus.message` can make handlers run with payloads of their choosing**, for any registered type. Handlers must treat payloads as untrusted input: validate them, and never `eval`, unpickle or import anything they contain.
- **Payloads are stored in plain text** in `pgbus.message`, `pgbus.dead_letter` and, when `keep_log` is on, `pgbus.message_log`. Do not put secrets in them, or encrypt them in the application. PgBus never writes payloads to its logs.
- **Notifications carry no data.** `NOTIFY` payloads are empty; a role that can `LISTEN` learns only that a queue received something.
- **Sub-process handlers** receive the message and the host settings through a pipe between processes of the same user on the same machine, using pickle. They are never reached over the network.

If you find a way to make PgBus execute code, read data, or bypass these limits beyond what the database role already allows, that is a vulnerability: please report it as described above.
