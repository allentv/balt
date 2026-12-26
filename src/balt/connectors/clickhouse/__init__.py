"""ClickHouse source connector: public imports for the ``clickhouse`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``clickhouse_connect`` still loads lazily on
first use and core stays pyarrow-only. Streams are caller-declared bindings —
there is no ``schemas.py`` (ClickHouse tables are caller-specific, the
postgres/mysql pattern).
"""

from balt.connectors.clickhouse.connector import ClickHouseConnector, ClickHouseStream

__all__ = ["ClickHouseConnector", "ClickHouseStream"]
