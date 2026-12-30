"""Productboard source connector: public imports for the ``productboard`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.productboard.connector import (
    ProductboardAPIError,
    ProductboardConnector,
    ProductboardSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.productboard.schemas import (
    FEATURES_SCHEMA,
    FEATURES_SPEC,
    ITEMS_SCHEMA,
    ITEMS_SPEC,
    NOTES_SCHEMA,
    NOTES_SPEC,
)

__all__ = [
    "FEATURES_SCHEMA",
    "FEATURES_SPEC",
    "ITEMS_SCHEMA",
    "ITEMS_SPEC",
    "NOTES_SCHEMA",
    "NOTES_SPEC",
    "ProductboardAPIError",
    "ProductboardConnector",
    "ProductboardSettings",
    "Transport",
    "TransportResponse",
]
