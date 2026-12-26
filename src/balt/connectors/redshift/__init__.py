"""Redshift source connector: public imports for the ``redshift`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``psycopg`` still loads lazily on first use
and core stays pyarrow-only.
"""

from balt.connectors.redshift.connector import RedshiftConnector, RedshiftStream

__all__ = ["RedshiftConnector", "RedshiftStream"]
