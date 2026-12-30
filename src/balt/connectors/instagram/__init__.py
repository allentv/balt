"""Instagram source connector: public imports for the ``instagram`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.instagram.connector import (
    InstagramConnector,
    InstagramSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.instagram.schemas import (
    ACCOUNT_INSIGHTS_SCHEMA,
    ACCOUNT_INSIGHTS_SPEC,
    MEDIA_SCHEMA,
    MEDIA_SPEC,
)

__all__ = [
    "ACCOUNT_INSIGHTS_SCHEMA",
    "ACCOUNT_INSIGHTS_SPEC",
    "MEDIA_SCHEMA",
    "MEDIA_SPEC",
    "InstagramConnector",
    "InstagramSettings",
    "Transport",
    "TransportResponse",
]
