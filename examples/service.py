"""Run the example queues as a service: `python -m examples.service` with PGBUS_DSN (or POSTGRES_URL) set.

Needs `pip install pgbus[service]`. Then, from another shell:

    curl localhost:8080/health/ready
    curl localhost:8080/status
    curl -X POST localhost:8080/registrations/example/print/pause
    curl -X POST localhost:8080/shutdown          # or Ctrl+C / SIGTERM: drains, then exits
"""

import os
import pathlib

from examples import handlers
from pgbus import Registry
from pgbus.service import ConsumerService, ServiceSettings

registry = Registry()
registry.register("example", "print", handlers.print_handler, keep_log=True)
registry.register("example", "sleep", handlers.sleep_handler)
registry.register("example", "forward", handlers.forward_handler)
registry.register("example", "fail", handlers.failing_handler)
# A long, memory-hungry job: a new process per message, kept alive by lease renewal.
registry.register("reports", "build", handlers.report_handler, isolation="fresh", lease_seconds=60)


def main() -> None:
    overrides = {}
    if "PGBUS_DSN" not in os.environ and "POSTGRES_URL" in os.environ:
        overrides["dsn"] = os.environ["POSTGRES_URL"]
    settings = ServiceSettings.load(str(pathlib.Path(__file__).with_name("service.yaml")), **overrides)
    ConsumerService(settings, registry).run()


if __name__ == "__main__":
    main()
