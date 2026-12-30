"""Shopify source connector: public imports for the ``shopify`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.shopify.connector import (
    ShopifyAPIError,
    ShopifyConnector,
    ShopifySettings,
    Transport,
    TransportResponse,
)
from balt.connectors.shopify.schemas import (
    CUSTOMERS_SCHEMA,
    CUSTOMERS_SPEC,
    ORDERS_SCHEMA,
    ORDERS_SPEC,
    PRODUCTS_SCHEMA,
    PRODUCTS_SPEC,
)

__all__ = [
    "CUSTOMERS_SCHEMA",
    "CUSTOMERS_SPEC",
    "ORDERS_SCHEMA",
    "ORDERS_SPEC",
    "PRODUCTS_SCHEMA",
    "PRODUCTS_SPEC",
    "ShopifyAPIError",
    "ShopifyConnector",
    "ShopifySettings",
    "Transport",
    "TransportResponse",
]
