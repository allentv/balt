"""RevenueCat source connector: public imports for the ``revenuecat`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.revenuecat.connector import (
    RevenueCatConnector,
    RevenueCatSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.revenuecat.schemas import (
    SUBSCRIBERS_SCHEMA,
    SUBSCRIBERS_SPEC,
    TRANSACTIONS_SCHEMA,
    TRANSACTIONS_SPEC,
)

__all__ = [
    "SUBSCRIBERS_SCHEMA",
    "SUBSCRIBERS_SPEC",
    "TRANSACTIONS_SCHEMA",
    "TRANSACTIONS_SPEC",
    "RevenueCatConnector",
    "RevenueCatSettings",
    "Transport",
    "TransportResponse",
]
