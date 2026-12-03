"""Scheduled raw Telegram comment ingestion; no analysis or web application."""
import asyncio
import fcntl
import os
from pathlib import Path

from dagster import (
    AssetExecutionContext, AssetSelection, DefaultScheduleStatus,
    Definitions, Failure, MaterializeResult, ScheduleDefinition,
    asset, define_asset_job,
)


async def collect_profiles(log):
    from config import CHANNELS
    from db.engine import create_engine, session_factory
    from parser.dagster_collector import collect_incremental

    if not CHANNELS:
        raise RuntimeError("No configured channels")
    engine = create_engine()
    try:
        return await collect_incremental(session_factory(engine), CHANNELS, log)
    finally:
        await engine.dispose()


@asset(group_name="telegram", description="Raw comments from existing profiles in configured channels, stored in PostgreSQL.")
def telegram_comments(context: AssetExecutionContext):
    directory = Path(os.getenv("SESSION_DIR", "."))
    directory.mkdir(parents=True, exist_ok=True)
    # Protect the same Telegram session even from simultaneous manual runs.
    with (directory / "dagster-collector.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise Failure("Another Telegram collection is already running") from exc
        if not (directory / "my_session.session").is_file():
            raise Failure("Telegram session is missing; run scripts.login first")
        totals = asyncio.run(collect_profiles(context.log))
    if not totals["users"]:
        context.log.warning("No previously collected profiles in PostgreSQL")
    if totals["failed_channels"]:
        raise Failure("Collection incomplete; saved messages remain in PostgreSQL",
                      metadata=totals)
    return MaterializeResult(metadata=totals)


collection_job = define_asset_job(
    "collect_telegram_comments", selection=AssetSelection.assets(telegram_comments)
)
daily_collection = ScheduleDefinition(
    job=collection_job, cron_schedule="0 3 * * *",
    execution_timezone="Asia/Almaty",
    default_status=DefaultScheduleStatus.RUNNING,
)
defs = Definitions(assets=[telegram_comments], jobs=[collection_job],
                   schedules=[daily_collection])
