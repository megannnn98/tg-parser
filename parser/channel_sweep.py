from __future__ import annotations

from typing import Awaitable, Callable
from parser.telegram import FATAL_TG_ERRORS


async def sweep_channels(
    channels: list[str],
    logger,
    handler: Callable[[str], Awaitable[None]],
    *,
    fatal_message: Callable[[str], str],
) -> int:
    failed = 0
    for channel_username in channels:
        try:
            await handler(channel_username)
        except FATAL_TG_ERRORS:
            logger.error(fatal_message(channel_username))
            raise
        except Exception as exc:
            failed += 1
            # Keep the message and traceback: they are the only record of a night run.
            logger.error(f"[{channel_username}] failed, skipped: {exc!r}", exc_info=True)

    if failed:
        logger.warning(f"{failed} of {len(channels)} channels failed")

    return failed
