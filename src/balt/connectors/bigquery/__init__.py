"""BigQuery source connector: public imports for the ``bigquery`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so ``google-cloud-bigquery`` still loads lazily
on first use and core stays pyarrow-only.
"""

from balt.connectors.bigquery.connector import (
    BigQueryConnector,
    BigQuerySettings,
    BigQueryStream,
)

__all__ = ["BigQueryConnector", "BigQuerySettings", "BigQueryStream"]
