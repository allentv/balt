"""Pardot source connector: public imports for the ``pardot`` package.

The implementation lives in ``connector.py`` and the fixed stream schema in
``schemas.py``; this package initializer only re-exports the public names.
"""

from balt.connectors.pardot.connector import (
    PardotApiError,
    PardotConnector,
    PardotSettings,
    PardotStream,
    Transport,
    TransportResponse,
)
from balt.connectors.pardot.schemas import PARDOT_RECORD_SCHEMA, records_stream_spec

__all__ = [
    "PARDOT_RECORD_SCHEMA",
    "PardotApiError",
    "PardotConnector",
    "PardotSettings",
    "PardotStream",
    "Transport",
    "TransportResponse",
    "records_stream_spec",
]
