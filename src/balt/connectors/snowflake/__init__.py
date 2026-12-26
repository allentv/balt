"""Snowflake source connector: public imports for the ``snowflake`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``snowflake-connector-python`` still loads
lazily on first use and core stays pyarrow-only.
"""

from balt.connectors.snowflake.connector import (
    SnowflakeConnector,
    SnowflakeSettings,
    SnowflakeStream,
)

__all__ = ["SnowflakeConnector", "SnowflakeSettings", "SnowflakeStream"]
