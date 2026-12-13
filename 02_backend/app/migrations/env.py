"""Alembic environment: online mode only, against config.DATABASE_URL.

The whole upgrade runs in one transaction (Postgres has transactional DDL), so
a failing migration leaves the schema and `alembic_version` untouched. A
transaction-scoped advisory lock serialises concurrent runners (e.g. two
containers starting at once): the second one waits, then finds nothing to do.
"""
from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, pool, text

from config import DATABASE_URL
from services.locks import NS_MIGRATIONS

if context.config.config_file_name is not None:
    fileConfig(context.config.config_file_name, disable_existing_loggers=False)


def run_migrations_online() -> None:
    engine = create_engine(DATABASE_URL, poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection, target_metadata=None)
        with context.begin_transaction():
            connection.execute(
                text("SELECT pg_advisory_xact_lock(:ns, hashtext('alembic'))"),
                {"ns": NS_MIGRATIONS},
            )
            context.run_migrations()


if context.is_offline_mode():
    raise SystemExit("Offline (--sql) mode is not supported; run against a database.")

run_migrations_online()
