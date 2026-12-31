"""Chromadb source connector: public imports for the ``chromadb`` package.

The implementation lives in ``connector.py``; this initializer only
re-exports the public names, so the ``chromadb`` client still loads lazily
on first extract and core stays pyarrow-only. There is no ``schemas.py``:
Chroma collections are schemaless, so streams are caller-declared
``ChromadbStream`` bindings, not fixed module-level specs.
"""

from balt.connectors.chromadb.connector import (
    ChromadbConnector,
    ChromadbSettings,
    ChromadbStream,
    Connect,
)

__all__ = ["ChromadbConnector", "ChromadbSettings", "ChromadbStream", "Connect"]
