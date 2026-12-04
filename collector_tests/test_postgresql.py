"""Real PostgreSQL, fake Telegram: no external network or live credentials."""
import asyncio
import logging
import os
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert

from db.engine import create_engine, session_factory
from db.models import Channel, RawCollectionCursor, RawTelegramMessage
from db.repositories import upsert_channel
from parser.dagster_collector import collect_chat, message_row

URL = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL is not set")
LOG = logging.getLogger(__name__)


def msg(mid, text="text"):
    return SimpleNamespace(
        id=mid, text=text, date=datetime.now(timezone.utc),
        from_user=SimpleNamespace(id=42),
    )


class FakeClient:
    def __init__(self, messages, fail_after=None):
        self.messages = messages
        self.fail_after = fail_after
        self.offsets = []
        self.visited = []

    async def get_chat_history(self, chat_id, offset_id=0):
        self.offsets.append(offset_id)
        yielded = 0
        for item in self.messages:
            if offset_id and item.id >= offset_id:
                continue
            if self.fail_after is not None and yielded == self.fail_after:
                raise ConnectionError("simulated Telegram interruption")
            self.visited.append(item.id)
            yielded += 1
            yield item


async def with_database(check):
    engine = create_engine(URL)
    sessions = session_factory(engine)
    unique = uuid4()
    chat_id = -(unique.int % (1 << 50) + 1)
    channel_id = None
    try:
        async with sessions.begin() as session:
            channel_id = await upsert_channel(session, f"test_{unique.hex}", chat_id)
        await check(sessions, chat_id, channel_id)
    finally:
        if channel_id is not None:
            async with sessions.begin() as session:
                await session.execute(delete(RawTelegramMessage).where(RawTelegramMessage.chat_id == chat_id))
                await session.execute(delete(RawCollectionCursor).where(RawCollectionCursor.chat_id == chat_id))
                await session.execute(delete(Channel).where(Channel.id == channel_id))
        await engine.dispose()


async def state(sessions, chat_id):
    async with sessions() as session:
        cursor = await session.get(RawCollectionCursor, chat_id)
        ids = list(await session.scalars(
            select(RawTelegramMessage.message_id)
            .where(RawTelegramMessage.chat_id == chat_id)
            .order_by(RawTelegramMessage.message_id)
        ))
        return (
            None if cursor is None else (cursor.last_message_id, cursor.scan_high_id, cursor.scan_offset_id),
            ids,
        )


def test_resume_and_next_increment(caplog):
    caplog.set_level(logging.INFO)
    async def check(sessions, chat_id, channel_id):
        initial = [msg(i) for i in range(10, 0, -1)]
        failed = FakeClient(initial, fail_after=5)
        with pytest.raises(ConnectionError):
            await collect_chat(sessions, failed, chat_id, channel_id, "channel", LOG, batch_size=2)
        assert await state(sessions, chat_id) == ((0, 10, 7), [7, 8, 9, 10])
        assert "resume_offset=7" in caplog.text

        resumed = FakeClient([msg(12), msg(11), *initial])
        result = await collect_chat(sessions, resumed, chat_id, channel_id, "channel", LOG, batch_size=2)
        assert resumed.offsets == [7]
        assert resumed.visited == [6, 5, 4, 3, 2, 1]
        assert result["new"] == 6
        assert await state(sessions, chat_id) == ((10, None, None), list(range(1, 11)))

        next_run = FakeClient([msg(12), msg(11), *initial])
        result = await collect_chat(sessions, next_run, chat_id, channel_id, "channel", LOG, batch_size=2)
        assert result["new"] == 2
        assert next_run.visited == [12, 11, 10]
        assert await state(sessions, chat_id) == ((12, None, None), list(range(1, 13)))

        repeated = FakeClient([msg(12), msg(11), *initial])
        result = await collect_chat(sessions, repeated, chat_id, channel_id, "channel", LOG, batch_size=2)
        assert result["new"] == 0
        assert await state(sessions, chat_id) == ((12, None, None), list(range(1, 13)))
    asyncio.run(with_database(check))


def test_failed_batch_and_deduplication():
    async def check(sessions, chat_id, channel_id):
        # An already committed row from a pre-upgrade interrupted scan.
        async with sessions.begin() as session:
            await session.execute(insert(RawTelegramMessage).values(
                message_row(msg(6), chat_id, channel_id, "discussion")
            ))
        # PostgreSQL rejects NUL in text. First batch commits; the second rolls back.
        failed = FakeClient([msg(6), msg(5), msg(4), msg(3, "bad\x00text"), msg(2), msg(1)])
        from sqlalchemy.exc import DBAPIError
        with pytest.raises(DBAPIError):
            await collect_chat(sessions, failed, chat_id, channel_id, "discussion", LOG, batch_size=2)
        assert await state(sessions, chat_id) == ((0, 6, 5), [5, 6])

        resumed = FakeClient([msg(i) for i in range(6, 0, -1)])
        result = await collect_chat(sessions, resumed, chat_id, channel_id, "discussion", LOG, batch_size=2)
        assert resumed.offsets == [5]
        assert result["new"] == 4
        assert await state(sessions, chat_id) == ((6, None, None), list(range(1, 7)))
    asyncio.run(with_database(check))
