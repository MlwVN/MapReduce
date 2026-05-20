"""Alembic environment.

Pulls the database URL from MANAGER_DATABASE_URL at runtime so the same
config file works in dev (Postgres on localhost), CI (sqlite in-memory),
and production (managed Postgres).

target_metadata points at services.manager.models.Base.metadata so that
`alembic revision --autogenerate -m "..."` can diff against the live
SQLAlchemy models.
"""
import os
from logging.config import fileConfig

from sqlalchemy import engine_from_config, pool

from alembic import context

# Import the project metadata so autogenerate can introspect.
from services.manager.database import Base
import services.manager.models  # noqa: F401  -- registers tables on Base


config = context.config

# Honor the env var if set; otherwise use whatever's in alembic.ini.
runtime_url = os.environ.get("MANAGER_DATABASE_URL")
if runtime_url:
    config.set_main_option("sqlalchemy.url", runtime_url)

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Generate SQL without a live DB connection. Useful for review."""
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Connect to the DB and apply migrations."""
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(
            connection=connection, target_metadata=target_metadata,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
