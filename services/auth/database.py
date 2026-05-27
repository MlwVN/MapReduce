"""Database setup for the Auth Service.

Separate DATABASE_URL from the Manager so the two services can run against
different Postgres instances if desired. In a small deployment they can
share one cluster with different logical databases.
"""
import os

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker, declarative_base


DATABASE_URL = os.environ.get(
    "AUTH_DATABASE_URL",
    "postgresql+psycopg2://auth:auth@localhost:5432/auth",
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True, future=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)
Base = declarative_base()


def get_db() -> Session:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
