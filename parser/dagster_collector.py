"""Daily raw comment collection, with one durable checkpoint per discussion."""
from __future__ import annotations

import hashlib
from collections import defaultdict

from sqlalchemy import select
from db.models import Channel, CollectionCursor, User
from parser.channel_sweep import resolve_channel_context, sweep_channels
from parser.telegram import UserComment, _utc, get_client
from services.ingest import CommentIngest


def profile_fingerprint(tg_ids) -> str:
    return hashlib.sha256(",".join(map(str, sorted(tg_ids))).encode()).hexdigest()


async def scan_history(history, cutoff, profiles, save_batch, batch_size=500):
    """Consume newest-first history. Return progress only after all writes succeed."""
    high = cutoff
    scanned = fetched = inserted = 0
    pending = defaultdict(list)
    pending_count = 0

    async def flush():
        nonlocal inserted, pending_count
        for user_id, comments in pending.items():
            inserted += await save_batch(user_id, comments)
        pending.clear()
        pending_count = 0

    async for msg in history:
        if msg.id <= cutoff:
            break
        high = max(high, msg.id)
        scanned += 1
        author = getattr(msg, "from_user", None)
        if author is None or author.id not in profiles or not msg.text:
            continue
        pending[profiles[author.id]].append(UserComment(msg.id, _utc(msg.date), msg.text))
        fetched += 1
        pending_count += 1
        if pending_count >= batch_size:
            await flush()
    await flush()
    return high, scanned, fetched, inserted


async def collect_incremental(sessions, channels, log):
    async with sessions() as session:
        profiles = dict((await session.execute(
            select(User.tg_id, User.id).where(User.profile_collected_at.is_not(None))
        )).all())
    totals = dict(users=len(profiles), channels=len(channels), scanned=0,
                  fetched=0, new=0, duplicates=0, failed_channels=0)
    details = {}
    if not profiles:
        return totals
    fingerprint = profile_fingerprint(profiles)
    ingest = CommentIngest(sessions)
    async with get_client() as client:
        async def one(username):
            details[username] = {"status": "started"}
            log.info("Collecting channel %s", username)
            try:
                channel = await resolve_channel_context(client, username, log)
                if channel is None:
                    details[username] = {"status": "no_discussion"}
                    return
                async with sessions() as session:
                    old = await session.scalar(select(Channel).where(Channel.username == username))
                    if old is not None and old.linked_chat_id is not None and old.linked_chat_id != channel.linked_chat_id:
                        raise RuntimeError("Discussion changed; existing message IDs may conflict")
                channel_id = await ingest.save_channel(
                    username, getattr(channel.chat, "id", None), channel.linked_chat_id
                )
                async with sessions() as session:
                    cursor = await session.get(CollectionCursor, channel_id)
                    cutoff = (cursor.last_message_id if cursor is not None
                              and cursor.profile_hash == fingerprint
                              and cursor.linked_chat_id == channel.linked_chat_id else 0)

                async def save(user_id, comments):
                    return await ingest.save_user_comments(user_id, channel_id, comments)

                high, scanned, fetched, inserted = await scan_history(
                    client.get_chat_history(channel.linked_chat_id), cutoff, profiles, save
                )
                # Batches are already committed. If this checkpoint write fails,
                # the next run safely replays them using existing deduplication.
                async with sessions.begin() as session:
                    await session.merge(CollectionCursor(
                        channel_id=channel_id, linked_chat_id=channel.linked_chat_id,
                        profile_hash=fingerprint, last_message_id=high,
                    ))
                totals["scanned"] += scanned
                totals["fetched"] += fetched
                totals["new"] += inserted
                totals["duplicates"] += fetched - inserted
                details[username] = dict(status="done", scanned=scanned, fetched=fetched,
                                         new=inserted, cursor=high)
                log.info("Channel %s: scanned=%d fetched=%d new=%d", username, scanned, fetched, inserted)
            except Exception:
                details[username] = {"status": "failed"}
                raise

        # Dagster's logger has error/warning methods; sweep_channels uses
        # exception(), so retain the project's standard logging adapter.
        from parser.logger import get_logger
        totals["failed_channels"] = await sweep_channels(
            channels, get_logger("dagster_collector"), one,
            fatal_message=lambda username: f"Fatal Telegram session error in {username}",
        )
    totals["channel_details"] = details
    return totals
