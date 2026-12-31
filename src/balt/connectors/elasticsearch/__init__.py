"""Elasticsearch source connector: public imports for the ``elasticsearch`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so the ``elasticsearch`` client still loads lazily
on first use and core stays pyarrow-only.
"""

from balt.connectors.elasticsearch.connector import ElasticsearchConnector, ElasticsearchStream

__all__ = ["ElasticsearchConnector", "ElasticsearchStream"]
