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
    from sqlalchemy import select
    from config import CHANNELS
    from db.engine import create_engine, session_factory
    from db.models import User
    from parser.user_collector import UserCollectorConfig, collect_user_comments

    if not CHANNELS:
        raise RuntimeError("No configured channels")
    engine = create_engine()
    try:
        sessions = session_factory(engine)
        async with sessions() as session:
            ids = list(await session.scalars(
                select(User.tg_id).where(User.profile_collected_at.is_not(None))
                .order_by(User.tg_id)
            ))
        totals = dict(users=len(ids), channels=len(CHANNELS), fetched=0,
                      new=0, duplicates=0, failed_channels=0)
        cfg = UserCollectorConfig(channels=CHANNELS)
        for index, tg_id in enumerate(ids, 1):
            log.info("Collecting profile %d/%d", index, len(ids))
            result = await collect_user_comments(sessions, cfg, tg_id)
            totals["fetched"] += result.fetched
            totals["new"] += result.new
            totals["duplicates"] += result.duplicates
            totals["failed_channels"] += result.channels_failed
        return totals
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
