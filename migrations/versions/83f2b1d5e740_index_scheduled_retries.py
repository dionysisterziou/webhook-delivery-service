"""Index scheduled retries in polling order.

Revision ID: 83f2b1d5e740
Revises: 6c8ef12a90bd
"""

import sqlalchemy as sa
from alembic import op

revision: str = "83f2b1d5e740"
down_revision: str = "6c8ef12a90bd"
branch_labels: None = None
depends_on: None = None


def upgrade() -> None:
    op.create_index(
        "idx_retry_scheduled",
        "webhook_deliveries",
        ["next_attempt_at", "id"],
        postgresql_where=sa.text("status = 'retry_scheduled'"),
    )


def downgrade() -> None:
    op.drop_index("idx_retry_scheduled", table_name="webhook_deliveries")
