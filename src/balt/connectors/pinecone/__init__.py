"""Pinecone source connector: public imports for the ``pinecone`` package.

The implementation lives in ``connector.py``; this initializer only
re-exports the public names, so the Pinecone SDK still loads lazily on first
extract and core stays pyarrow-only. Streams are caller-declared bindings —
there is no ``schemas.py`` for this schemaless source.
"""

from balt.connectors.pinecone.connector import (
    PineconeConnector,
    PineconeSettings,
    PineconeStream,
)

__all__ = ["PineconeConnector", "PineconeSettings", "PineconeStream"]
