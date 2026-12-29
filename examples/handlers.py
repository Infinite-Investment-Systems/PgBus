"""Example handlers, registered in examples/consumer.py."""

import asyncio
import logging

from pgbus import HandlerContext, Message

logger = logging.getLogger(__name__)


async def print_handler(context: HandlerContext, message: Message) -> None:
    logger.info('"%s" was sent to %s', message.payload, message.queue_name)


async def sleep_handler(context: HandlerContext, message: Message) -> None:
    logger.info("Sleeping %s seconds on %s", message.payload, message.queue_name)
    await asyncio.sleep(float(message.payload))


async def forward_handler(context: HandlerContext, message: Message) -> None:
    """Sends a follow-up message on the worker's own connection: it commits together with this message."""
    await context.send("example", "print", payload=f"forwarded: {message.payload}")


async def failing_handler(context: HandlerContext, message: Message) -> None:
    raise ValueError(message.payload)


def build_worker_state() -> dict:
    """Process pool initializer (HostSettings.subprocess_initializer): runs once per worker process. Build the
    application's container, pools and clients here; the value is context.state in sub-process handlers."""
    return {"greeting": "hello from a worker process"}


async def report_handler(context: HandlerContext, message: Message) -> None:
    """A sub-process handler: runs in a worker process, with the initializer's value as context.state."""
    logger.info("%s: report %s", context.state["greeting"], message.payload)
