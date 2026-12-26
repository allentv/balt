"""MySQL source connector: public imports for the ``mysql`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``pymysql`` still loads lazily on first use
and core stays pyarrow-only.
"""

from balt.connectors.mysql.connector import MySQLConnector, MySQLStream

__all__ = ["MySQLConnector", "MySQLStream"]
