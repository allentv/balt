"""Iterable source connector: public imports for the ``iterable`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.iterable.connector import (
    IterableAPIError,
    IterableConnector,
    IterableSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.iterable.schemas import (
    CAMPAIGNS_SCHEMA,
    CAMPAIGNS_SPEC,
    CATALOG_ITEMS_SCHEMA,
    CATALOG_ITEMS_SPEC,
    catalog_items_spec,
)

__all__ = [
    "CAMPAIGNS_SCHEMA",
    "CAMPAIGNS_SPEC",
    "CATALOG_ITEMS_SCHEMA",
    "CATALOG_ITEMS_SPEC",
    "IterableAPIError",
    "IterableConnector",
    "IterableSettings",
    "Transport",
    "TransportResponse",
    "catalog_items_spec",
]
