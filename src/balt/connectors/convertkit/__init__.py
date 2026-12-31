"""ConvertKit (Kit) source connector: public imports for the ``convertkit`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.convertkit.connector import (
    ConvertKitAPIError,
    ConvertKitConnector,
    ConvertKitSettings,
    TransportResponse,
)
from balt.connectors.convertkit.schemas import (
    CAMPAIGNS_SCHEMA,
    CAMPAIGNS_SPEC,
    SUBSCRIBERS_SCHEMA,
    SUBSCRIBERS_SPEC,
)

__all__ = [
    "CAMPAIGNS_SCHEMA",
    "CAMPAIGNS_SPEC",
    "SUBSCRIBERS_SCHEMA",
    "SUBSCRIBERS_SPEC",
    "ConvertKitAPIError",
    "ConvertKitConnector",
    "ConvertKitSettings",
    "TransportResponse",
]
