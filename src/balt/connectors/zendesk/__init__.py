"""Zendesk source connector: public imports for the ``zendesk`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.zendesk.connector import (
    Transport,
    TransportResponse,
    ZendeskConnector,
    ZendeskSettings,
)
from balt.connectors.zendesk.schemas import (
    TICKETS_SCHEMA,
    TICKETS_SPEC,
    USERS_SCHEMA,
    USERS_SPEC,
)

__all__ = [
    "TICKETS_SCHEMA",
    "TICKETS_SPEC",
    "USERS_SCHEMA",
    "USERS_SPEC",
    "Transport",
    "TransportResponse",
    "ZendeskConnector",
    "ZendeskSettings",
]
