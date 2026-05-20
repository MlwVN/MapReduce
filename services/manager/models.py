"""SQLAlchemy models matching the design doc schema (section "Database Schema
(Manager Service State)").

Two tables:
  - jobs:        immutable per-submission configuration
  - checkpoints: mutable execution state, single-writer (the Master Job)

The 1:1 relationship is enforced by making `checkpoints.job_id` both PK and
FK with ON DELETE CASCADE — so deleting a job row wipes its checkpoint too.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import relationship

from services.manager.database import Base


# Valid status values. The design doc lists PENDING..FAILED; CANCELLED is
# an operational extension for user-initiated `mr cancel`.
JOB_STATUSES = (
    "PENDING", "MAPPING", "GROUPING", "REDUCING", "COMPLETE", "FAILED", "CANCELLED",
)
PHASE_VALUES = (
    "PENDING", "MAPPING", "GROUPING", "REDUCING", "COMPLETE", "FAILED", "CANCELLED",
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Job(Base):
    __tablename__ = "jobs"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), nullable=False, index=True)
    status = Column(String(20), nullable=False, default="PENDING")

    num_mappers = Column(Integer, nullable=False)
    num_reducers = Column(Integer, nullable=False)

    input_bucket = Column(String(255), nullable=False)
    input_path = Column(String(255), nullable=False)
    mapper_path = Column(String(255), nullable=False)   # SFS path to mapper.py
    reducer_path = Column(String(255), nullable=False)  # SFS path to reducer.py
    output_path = Column(String(255), nullable=False)

    # Populated once the K8s Master Job has been created. Prevents duplicate
    # creates on retried /manager/jobs calls.
    master_job_name = Column(String(255), nullable=True)
    error_message = Column(Text, nullable=True)

    # Optional Idempotency-Key from the client. If a second POST /manager/jobs
    # arrives with the same key, we return the existing row instead of
    # creating a new one. Required for safely scaling the Manager past
    # replicas: 1 — without it, two replicas racing on the same retried
    # client request would insert two `jobs` rows for one logical submission.
    idempotency_key = Column(String(255), nullable=True, unique=True, index=True)

    created_at = Column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=_utcnow,
    )

    checkpoint = relationship(
        "Checkpoint",
        uselist=False,
        back_populates="job",
        cascade="all, delete-orphan",
    )


class Checkpoint(Base):
    __tablename__ = "checkpoints"

    job_id = Column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        primary_key=True,
    )
    phase = Column(String(20), nullable=False, default="PENDING")
    completed_mappers = Column(JSONB, nullable=False, default=list)
    # is_grouped column dropped in alembic migration 0002. The original
    # design doc had a separate Grouper phase tracked by this boolean,
    # but improvement #2 moved partitioning into the mappers — there's
    # nothing for this column to mean anymore.
    completed_reducers = Column(JSONB, nullable=False, default=list)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=_utcnow,
    )

    job = relationship("Job", back_populates="checkpoint")


class WorkerStatus(Base):
    """One row per individual worker (mapper or reducer) execution.

    Replaces the JSONB `completed_mappers` / `completed_reducers` arrays
    on the checkpoints table with a real relational structure. Why:

      - Lost-update safety: each worker owns its own row, so concurrent
        writes can't clobber each other. The single-writer rule on the
        checkpoint arrays becomes structurally unnecessary.
      - Per-worker timing: started_at / finished_at give us straggler
        detection for free, which is the foundation for speculative
        execution (#6 in the design plan).
      - Granular failure attribution: error_message per worker, not per
        phase, so a debugger can see "mapper 17 OOM'd at 12:04:33".

    The legacy `checkpoints` table is kept and still updated by the
    Master during the transition. Both can be read; new code should
    prefer this table.
    """
    __tablename__ = "worker_status"

    job_id = Column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        primary_key=True,
    )
    role = Column(String(16), primary_key=True)   # 'mapper' | 'reducer'
    index = Column(Integer, primary_key=True)
    status = Column(String(16), nullable=False, default="PENDING")
    # Valid: PENDING, RUNNING, COMPLETE, FAILED
    started_at = Column(DateTime(timezone=True), nullable=True)
    finished_at = Column(DateTime(timezone=True), nullable=True)
    error_message = Column(Text, nullable=True)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=_utcnow,
    )
