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
