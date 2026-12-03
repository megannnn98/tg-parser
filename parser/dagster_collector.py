"""Incremental ingestion of channel posts and linked discussion histories."""
from __future__ import annotations

from sqlalchemy.dialects.postgresql import insert

from db.models import RawCollectionCursor, RawTelegramMessage
from db.repositories import upsert_channel
from parser.channel_sweep import sweep_channels
from parser.logger import get_logger
from parser.telegram import _utc, get_chat_with_retry, get_client


def enum_value(value):
    return getattr(value, "value", None) if value is not None else None


def message_row(msg, chat_id, channel_id, source):
    author = getattr(msg, "from_user", None)
    sender_chat = getattr(msg, "sender_chat", None)
    date = getattr(msg, "date", None)
    return dict(
        chat_id=chat_id,
        message_id=msg.id,
        channel_id=channel_id,
        source=source,
        sender_user_id=author.id if author else None,
        sender_chat_id=sender_chat.id if sender_chat else None,
        date=_utc(date) if date else None,
        text=getattr(msg, "text", None) or getattr(msg, "caption", None),
        reply_to_message_id=getattr(msg, "reply_to_message_id", None),
        media_type=enum_value(getattr(msg, "media", None)),
        service_type=enum_value(getattr(msg, "service", None)),
    )


async def scan_history(history, cutoff, chat_id, channel_id, source, save_batch, batch_size=500):
    """Newest-first history; no sender or content filtering."""
    high = cutoff
    scanned = inserted = 0
    pending = []
    async for msg in history:
        if msg.id <= cutoff:
            break
        high = max(high, msg.id)
        scanned += 1
        pending.append(message_row(msg, chat_id, channel_id, source))
        if len(pending) >= batch_size:
            inserted += await save_batch(pending)
            pending = []
    if pending:
        inserted += await save_batch(pending)
    return high, scanned, inserted


async def collect_chat(sessions, client, chat_id, channel_id, source):
    async with sessions() as session:
        cursor = await session.get(RawCollectionCursor, chat_id)
        cutoff = cursor.last_message_id if cursor else 0

    async def save(rows):
        stmt = insert(RawTelegramMessage).values(rows).on_conflict_do_nothing(
            index_elements=[RawTelegramMessage.chat_id, RawTelegramMessage.message_id]
        ).returning(RawTelegramMessage.message_id)
        async with sessions.begin() as session:
            return len((await session.execute(stmt)).all())

    high, scanned, inserted = await scan_history(
        client.get_chat_history(chat_id), cutoff, chat_id, channel_id, source, save
    )
    # Only advance after the full scan and all committed batches.
    async with sessions.begin() as session:
        stmt = insert(RawCollectionCursor).values(chat_id=chat_id, last_message_id=high)
        await session.execute(stmt.on_conflict_do_update(
            index_elements=[RawCollectionCursor.chat_id],
            set_={"last_message_id": stmt.excluded.last_message_id},
        ))
    return dict(status="done", scanned=scanned, new=inserted, cursor=high)


async def collect_incremental(sessions, channels, log):
    totals = dict(channels=len(channels), chats=0, scanned=0, new=0,
                  duplicates=0, failed_channels=0)
    details = {}
    async with get_client() as client:
        async def one(username):
            detail = details[username] = {"status": "started", "chats": {}}
            log.info("Collecting channel %s", username)
            try:
                chat = await get_chat_with_retry(client, username, log)
                linked = getattr(chat, "linked_chat", None)
                async with sessions.begin() as session:
                    channel_id = await upsert_channel(
                        session, username, chat.id, linked.id if linked else None
                    )
                sources = [(chat.id, "channel")]
                if linked and linked.id != chat.id:
                    sources.append((linked.id, "discussion"))
                for chat_id, source in sources:
                    detail["chats"][source] = {"status": "started"}
                    try:
                        result = await collect_chat(sessions, client, chat_id, channel_id, source)
                    except Exception:
                        detail["chats"][source] = {"status": "failed"}
                        raise
                    detail["chats"][source] = result
                    totals["chats"] += 1
                    totals["scanned"] += result["scanned"]
                    totals["new"] += result["new"]
                    totals["duplicates"] += result["scanned"] - result["new"]
                detail["status"] = "done"
            except Exception:
                detail["status"] = "failed"
                raise

        totals["failed_channels"] = await sweep_channels(
            channels, get_logger("dagster_collector"), one,
            fatal_message=lambda username: f"Fatal Telegram session error in {username}",
        )
    totals["channel_details"] = details
    return totals
