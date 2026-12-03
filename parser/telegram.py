import asyncio
import os
from datetime import datetime, timezone
from pathlib import Path

from pyrogram import Client
from pyrogram.errors import AuthKeyDuplicated, FloodWait, Unauthorized
from config import API_ID, API_HASH
from parser.logger import get_logger

# Session is dead: retrying the next channel cannot succeed.
FATAL_TG_ERRORS = (Unauthorized, AuthKeyDuplicated)

logger = get_logger("telegram")


def _utc(date: datetime) -> datetime:
    # Pyrogram gives a naive datetime in the local time of this process;
    # astimezone() reads it that way, so the instant survives any TZ setting.
    return date.astimezone(timezone.utc)


def get_client():
    # Pyrogram defaults workdir to Path(sys.argv[0]).parent, which is the
    # entry point's own directory (e.g. /usr/local/bin for `uvicorn ...`),
    # not the project directory - it must be pinned explicitly so the
    # session file resolves the same way under any entry point. SESSION_DIR
    # moves it out of the project, to a volume that outlives the container.
    return Client(
        "my_session",
        api_id=API_ID,
        api_hash=API_HASH,
        sleep_threshold=60,
        workdir=Path(os.getenv("SESSION_DIR") or Path.cwd()),
    )


async def get_chat_with_retry(tg_client, chat_id, logger=logger, sleep_fn=None):
    try:
        return await tg_client.get_chat(chat_id)
    except FATAL_TG_ERRORS:
        raise
    except FloodWait as exc:
        wait = exc.value + 1
        logger.warning(f"FloodWait {wait}s on get_chat({chat_id!r}), waiting it out")
        await (sleep_fn or asyncio.sleep)(wait)

    return await tg_client.get_chat(chat_id)
