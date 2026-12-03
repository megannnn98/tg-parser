"""Remove the obsolete profile and analysis schema.

Revision ID: 0008
Revises: 0007
"""
from alembic import op

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None


def upgrade():
    # Explicitly ordered by foreign-key dependencies; no CASCADE.
    for name in (
        "chunk_embeddings", "message_embeddings", "embedding_models",
        "chunk_messages", "chunks", "chunk_sets", "analysis_cache",
        "collection_cursors", "messages", "legacy_messages", "users",
    ):
        op.drop_table(name)


def downgrade():
    raise RuntimeError("Legacy data cannot be restored by downgrade; restore the pre-deploy backup")
