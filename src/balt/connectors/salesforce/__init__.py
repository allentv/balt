"""Salesforce source connector: public imports for the ``salesforce`` package.

The implementation lives in ``connector.py`` and the fixed stream schema in
``schemas.py``; this package initializer only re-exports the public names.
"""

from balt.connectors.salesforce.connector import (
    SalesforceApiError,
    SalesforceConnector,
    SalesforceSettings,
    SalesforceStream,
)
from balt.connectors.salesforce.schemas import SALESFORCE_RECORDS_SCHEMA, records_stream_spec

__all__ = [
    "SALESFORCE_RECORDS_SCHEMA",
    "SalesforceApiError",
    "SalesforceConnector",
    "SalesforceSettings",
    "SalesforceStream",
    "records_stream_spec",
]
