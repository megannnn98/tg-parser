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
