"""Algolia source connector: public imports for the ``algolia`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so the ``algoliasearch`` client still loads
lazily on first use and core stays pyarrow-only.
"""

from balt.connectors.algolia.connector import AlgoliaConnector, AlgoliaStream

__all__ = ["AlgoliaConnector", "AlgoliaStream"]
