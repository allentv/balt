"""Iceberg source connector: public imports for the ``iceberg`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``pyiceberg`` still loads lazily on first
use and core stays pyarrow-only.
"""

from balt.connectors.iceberg.connector import IcebergConnector, IcebergStream

__all__ = ["IcebergConnector", "IcebergStream"]
