"""Postgres source connector: public imports for the ``postgres`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``psycopg`` still loads lazily on first use
and core stays pyarrow-only.
"""

from balt.connectors.postgres.connector import PostgresConnector, PostgresStream

__all__ = ["PostgresConnector", "PostgresStream"]
