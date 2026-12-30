"""Qdrant source connector: public imports for the ``qdrant`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so the ``qdrant`` client still loads lazily on
first use and core stays pyarrow-only. Streams are caller-declared bindings
(Qdrant payloads are schemaless), so there is no ``schemas.py``.
"""

from balt.connectors.qdrant.connector import QdrantConnector, QdrantSettings, QdrantStream

__all__ = ["QdrantConnector", "QdrantSettings", "QdrantStream"]
