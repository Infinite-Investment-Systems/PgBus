"""Send a few messages to the example queues: `python -m examples.producer` with POSTGRES_URL set.

Start examples.consumer first: it writes the registrations the producer validates against.
"""

import asyncio
import logging
import os

from pgbus import Bus


async def main() -> None:
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
    async with await Bus.from_connection_string(os.environ["POSTGRES_URL"]) as bus:
        for i in range(10):
            await bus.send("example", "print", payload=f"message #{i}")
        await bus.send("example", "sleep", payload="2")
        await bus.send("example", "forward", payload="hello")
        await bus.send("example", "fail", payload="this one is dead-lettered after its retries")


if __name__ == "__main__":
    asyncio.run(main())
