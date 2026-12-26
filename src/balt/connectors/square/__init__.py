"""Square source connector: public imports for the ``square`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.square.connector import (
    SquareConnector,
    SquareSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.square.schemas import (
    CATALOG_SPEC,
    CUSTOMERS_SPEC,
    ORDERS_SPEC,
    PAYMENTS_SPEC,
)

__all__ = [
    "CATALOG_SPEC",
    "CUSTOMERS_SPEC",
    "ORDERS_SPEC",
    "PAYMENTS_SPEC",
    "SquareConnector",
    "SquareSettings",
    "Transport",
    "TransportResponse",
]
