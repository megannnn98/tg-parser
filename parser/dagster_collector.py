"""Incremental ingestion of channel posts and linked discussion histories."""
from __future__ import annotations

from sqlalchemy.dialects.postgresql import insert

from db.models import RawCollectionCursor, RawTelegramMessage
from db.repositories import upsert_channel
from parser.channel_sweep import sweep_channels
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


async def scan_history(
    history, cutoff, chat_id, channel_id, source, save_batch,
    batch_size=500, scan_high=None, scan_offset=None,
):
    """Newest-first scan; save each batch together with its resume position."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    high = max(cutoff, scan_high or 0)
    scanned = inserted = 0
    pending = []
    async for msg in history:
        if msg.id <= cutoff:
            break
        # A resumed scan never includes newer messages outside its snapshot.
        if scan_offset is not None and msg.id >= scan_offset:
            continue
        high = max(high, msg.id)
        scanned += 1
        pending.append(message_row(msg, chat_id, channel_id, source))
        if len(pending) >= batch_size:
            inserted += await save_batch(pending, high, pending[-1]["message_id"])
            pending = []
    if pending:
        inserted += await save_batch(pending, high, pending[-1]["message_id"])
    return high, scanned, inserted


async def collect_chat(sessions, client, chat_id, channel_id, source, log, batch_size=500):
    async with sessions() as session:
        cursor = await session.get(RawCollectionCursor, chat_id)
        cutoff = cursor.last_message_id if cursor else 0
        scan_high = cursor.scan_high_id if cursor else None
        scan_offset = cursor.scan_offset_id if cursor else None

    if scan_offset is not None:
        log.info(f"Chat {chat_id} ({source}): resuming below message {scan_offset}, completed cursor={cutoff}")
    else:
        log.info(f"Chat {chat_id} ({source}): starting scan, completed cursor={cutoff}")

    async def checkpoint(session, completed, high, offset):
        stmt = insert(RawCollectionCursor).values(
            chat_id=chat_id, last_message_id=completed,
            scan_high_id=high, scan_offset_id=offset,
        )
        await session.execute(stmt.on_conflict_do_update(
            index_elements=[RawCollectionCursor.chat_id],
            set_={
                "last_message_id": stmt.excluded.last_message_id,
                "scan_high_id": stmt.excluded.scan_high_id,
                "scan_offset_id": stmt.excluded.scan_offset_id,
            },
        ))

    scanned_so_far = inserted_so_far = 0

    async def save(rows, high, offset):
        nonlocal scanned_so_far, inserted_so_far
        stmt = insert(RawTelegramMessage).values(rows).on_conflict_do_nothing(
            index_elements=[RawTelegramMessage.chat_id, RawTelegramMessage.message_id]
        ).returning(RawTelegramMessage.message_id)
        async with sessions.begin() as session:
            count = len((await session.execute(stmt)).all())
            # The rows and resume position must commit or roll back together.
            await checkpoint(session, cutoff, high, offset)
        scanned_so_far += len(rows)
        inserted_so_far += count
        log.info(
            f"Chat {chat_id} ({source}): scanned={scanned_so_far}, "
            f"new={inserted_so_far}, duplicates={scanned_so_far - inserted_so_far}, "
            f"resume_offset={offset}"
        )
        return count

    high, scanned, inserted = await scan_history(
        client.get_chat_history(chat_id, offset_id=scan_offset or 0),
        cutoff, chat_id, channel_id, source, save, batch_size,
        scan_high=scan_high, scan_offset=scan_offset,
    )
    # Promote the snapshot high-water mark only after reaching the old cursor.
    # A crash after the last batch is safe: the next run finishes the promotion.
    async with sessions.begin() as session:
        await checkpoint(session, high, None, None)
    log.info(f"Chat {chat_id} ({source}): finished, scanned={scanned}, new={inserted}, cursor={high}")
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
                        result = await collect_chat(sessions, client, chat_id, channel_id, source, log)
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
            channels, log, one,
            fatal_message=lambda username: f"Fatal Telegram session error in {username}",
        )
    totals["channel_details"] = details
    return totals
