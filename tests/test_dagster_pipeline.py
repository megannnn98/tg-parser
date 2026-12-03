import pytest
from dagster import Definitions, materialize
import dagster_pipeline as pipeline


def test_definitions():
    Definitions.validate_loadable(pipeline.defs)


def test_collect_success(monkeypatch, tmp_path):
    monkeypatch.setenv("SESSION_DIR", str(tmp_path))
    (tmp_path / "my_session.session").touch()

    async def fake(log):
        return dict(users=2, channels=3, fetched=5, new=2, duplicates=3, failed_channels=0)

    monkeypatch.setattr(pipeline, "collect_profiles", fake)
    result = materialize([pipeline.telegram_comments])
    assert result.success


def test_missing_session(monkeypatch, tmp_path):
    monkeypatch.setenv("SESSION_DIR", str(tmp_path))
    result = materialize([pipeline.telegram_comments], raise_on_error=False)
    assert not result.success


def test_partial_failure(monkeypatch, tmp_path):
    monkeypatch.setenv("SESSION_DIR", str(tmp_path))
    (tmp_path / "my_session.session").touch()

    async def fake(log):
        return dict(users=1, channels=2, fetched=3, new=1, duplicates=2, failed_channels=1)

    monkeypatch.setattr(pipeline, "collect_profiles", fake)
    result = materialize([pipeline.telegram_comments], raise_on_error=False)
    assert not result.success


def test_daily_schedule():
    assert pipeline.daily_collection.cron_schedule == "0 3 * * *"
    assert pipeline.daily_collection.execution_timezone == "Asia/Almaty"


def test_incremental_history():
    import asyncio
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from parser.dagster_collector import scan_history

    visited = []
    saved = []

    async def history():
        for mid, author, text in [(12, 99, "ignored"), (11, 7, "new"), (10, 7, "old"), (9, 7, "older")]:
            visited.append(mid)
            yield SimpleNamespace(id=mid, from_user=SimpleNamespace(id=author),
                                  text=text, date=datetime.now(timezone.utc))

    async def save(user_id, comments):
        saved.extend((user_id, c.message_id) for c in comments)
        return len(comments)

    assert asyncio.run(scan_history(history(), 10, {7: 42}, save)) == (12, 2, 1, 1)
    assert visited == [12, 11, 10]
    assert saved == [(42, 11)]


def test_failed_write_does_not_return_checkpoint():
    import asyncio
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from parser.dagster_collector import scan_history

    async def history():
        yield SimpleNamespace(id=11, from_user=SimpleNamespace(id=7),
                              text="new", date=datetime.now(timezone.utc))

    async def save(user_id, comments):
        raise RuntimeError("database failed")

    with pytest.raises(RuntimeError, match="database failed"):
        asyncio.run(scan_history(history(), 10, {7: 42}, save))


def test_profile_fingerprint_order_independent():
    from parser.dagster_collector import profile_fingerprint
    assert profile_fingerprint([1, 2]) == profile_fingerprint([2, 1])
    assert profile_fingerprint([1, 2]) != profile_fingerprint([1, 3])
