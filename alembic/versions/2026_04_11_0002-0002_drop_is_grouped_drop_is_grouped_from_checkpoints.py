"""drop is_grouped from checkpoints

Improvement #10 from the design critique. The `is_grouped` column was
inherited from the original design doc which had a separate Grouper
phase. Improvement #2 (mapper-side partitioning) eliminated the Grouper
entirely — mappers now hash-partition inline and reducers pull their
slice from every mapper.

The Master kept setting `is_grouped=True` at the end of the map phase
purely to preserve schema compatibility. This migration drops the
column. The Master commit immediately preceding this migration removes
the corresponding `cp.update(is_grouped=True)` write.

Downgrade is supported but irreversible from a semantic standpoint:
restoring the column gets you the field back but no caller will write
to it, so it'll always read False.

Revision ID: 0002_drop_is_grouped
Revises: 0001_baseline
Create Date: 2026-04-11
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "0002_drop_is_grouped"
down_revision: Union[str, None] = "0001_baseline"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.drop_column("checkpoints", "is_grouped")


def downgrade() -> None:
    # Restore the column with the same default it had originally so any
    # code that still reads it gets a sensible value.
    op.add_column(
        "checkpoints",
        sa.Column(
            "is_grouped",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
    )
