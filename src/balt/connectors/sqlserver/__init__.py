"""SQL Server source connector: public imports for the ``sqlserver`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``pytds`` still loads lazily on first use
and core stays pyarrow-only.
"""

from balt.connectors.sqlserver.connector import SqlServerConnector, SqlServerStream

__all__ = ["SqlServerConnector", "SqlServerStream"]
