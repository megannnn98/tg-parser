"""Database writes for the Telegram collector."""
from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from db.models import Channel


async def upsert_channel(
    session: AsyncSession,
    username: str,
    telegram_chat_id: int | None = None,
    linked_chat_id: int | None = None,
) -> int:
    stmt = insert(Channel).values(
        username=username,
        telegram_chat_id=telegram_chat_id,
        linked_chat_id=linked_chat_id,
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[Channel.username],
        set_={
            "telegram_chat_id": func.coalesce(
                stmt.excluded.telegram_chat_id, Channel.telegram_chat_id
            ),
            "linked_chat_id": func.coalesce(
                stmt.excluded.linked_chat_id, Channel.linked_chat_id
            ),
            "updated_at": func.now(),
        },
    ).returning(Channel.id)
    return (await session.execute(stmt)).scalar_one()


