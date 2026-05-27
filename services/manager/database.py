"""Database engine + session for the Manager Service.

Uses a single synchronous engine; FastAPI endpoints get a session per
request via the `get_db` dependency.
"""
import os

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker, declarative_base


DATABASE_URL = os.environ.get(
    "MANAGER_DATABASE_URL",
    "postgresql+psycopg2://manager:manager@localhost:5432/manager",
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True, future=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)
Base = declarative_base()


def get_db() -> Session:
    """FastAPI dependency: yields a session and guarantees close()."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
