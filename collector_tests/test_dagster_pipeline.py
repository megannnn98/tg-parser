import pytest
from dagster import Definitions, materialize
import dagster_pipeline as pipeline
from parser.dagster_collector import scan_history, message_row


def test_definitions():
    Definitions.validate_loadable(pipeline.defs)


def test_collect_success(monkeypatch, tmp_path):
    monkeypatch.setenv("SESSION_DIR", str(tmp_path))
    (tmp_path / "my_session.session").touch()

    async def fake(log):
        return dict(chats=3, channels=3, scanned=5, new=2, duplicates=3, failed_channels=0)

    monkeypatch.setattr(pipeline, "collect_channels", fake)
    result = materialize([pipeline.telegram_messages])
    assert result.success


def test_missing_session(monkeypatch, tmp_path):
    monkeypatch.setenv("SESSION_DIR", str(tmp_path))
    result = materialize([pipeline.telegram_messages], raise_on_error=False)
    assert not result.success


def test_partial_failure(monkeypatch, tmp_path):
    monkeypatch.setenv("SESSION_DIR", str(tmp_path))
    (tmp_path / "my_session.session").touch()

    async def fake(log):
        return dict(chats=1, channels=2, scanned=3, new=1, duplicates=2, failed_channels=1)

    monkeypatch.setattr(pipeline, "collect_channels", fake)
    result = materialize([pipeline.telegram_messages], raise_on_error=False)
    assert not result.success


def test_daily_schedule():
    assert pipeline.daily_collection.cron_schedule == "0 3 * * *"
    assert pipeline.daily_collection.execution_timezone == "Asia/Almaty"


def test_incremental_history_includes_every_sender_and_media():
    import asyncio
    from types import SimpleNamespace
    from datetime import datetime, timezone
    from parser.dagster_collector import scan_history

    visited, saved = [], []

    async def history():
        for mid, author, text in [(13, 99, "new"), (12, None, None), (11, 7, "other"), (10, 7, "old"), (9, 7, "older")]:
            visited.append(mid)
            yield SimpleNamespace(id=mid, from_user=SimpleNamespace(id=author) if author else None,
                                  text=text, date=datetime.now(timezone.utc),
                                  media=SimpleNamespace(value="photo") if mid == 12 else None)

    async def save(rows, high, offset):
        saved.extend(rows)
        return len(rows)

    assert asyncio.run(scan_history(history(), 10, -100123, 1, "discussion", save, batch_size=2)) == (13, 3, 3)
    assert visited == [13, 12, 11, 10]
    assert [r["sender_user_id"] for r in saved] == [99, None, 7]
    assert saved[1]["media_type"] == "photo"
    assert saved[1]["text"] is None


def test_failed_write_does_not_return_checkpoint():
    import asyncio
    from types import SimpleNamespace
    from parser.dagster_collector import scan_history

    async def history():
        yield SimpleNamespace(id=11, text="new")

    async def save(rows, high, offset):
        raise RuntimeError("database failed")

    with pytest.raises(RuntimeError, match="database failed"):
        asyncio.run(scan_history(history(), 10, -100123, 1, "channel", save))


def test_channel_post_without_user():
    from types import SimpleNamespace
    from parser.dagster_collector import message_row

    row = message_row(SimpleNamespace(id=7, caption="post", sender_chat=SimpleNamespace(id=-1009)), -1009, 1, "channel")
    assert row["sender_user_id"] is None
    assert row["sender_chat_id"] == -1009
    assert row["text"] == "post"
    assert row["source"] == "channel"


def test_skipped_channel_logs_error_and_traceback(caplog):
    import asyncio
    import logging

    from parser.channel_sweep import sweep_channels

    async def handler(username):
        raise ConnectionError("peer reset")

    logger = logging.getLogger("sweep-test")
    with caplog.at_level(logging.ERROR, logger="sweep-test"):
        failed = asyncio.run(sweep_channels(
            ["one"], logger, handler, fatal_message=lambda username: username,
        ))
    assert failed == 1
    record = caplog.records[0]
    assert "peer reset" in record.getMessage()
    assert record.exc_info and record.exc_info[0] is ConnectionError
