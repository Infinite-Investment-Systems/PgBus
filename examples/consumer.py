"""Run a host for the example queues: `python -m examples.consumer` with POSTGRES_URL set."""

import asyncio
import logging
import os

from examples import handlers
from pgbus import Bus, Host, HostSettings, schema


async def main() -> None:
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
    dsn = os.environ["POSTGRES_URL"]
    async with await Bus.from_connection_string(dsn) as bus:
        async with bus.connection() as conn:
            await schema.ensure(conn)
        host = Host(bus, dsn, HostSettings(max_workers_per_queue=2))
        host.register("example", "print", handlers.print_handler, keep_log=True)
        host.register("example", "sleep", handlers.sleep_handler)
        host.register("example", "forward", handlers.forward_handler)
        host.register("example", "fail", handlers.failing_handler)
        # Runs until SIGINT/SIGTERM (Ctrl+C on Windows), then stops gracefully.
        await host.run_until_signal()


if __name__ == "__main__":
    asyncio.run(main())
