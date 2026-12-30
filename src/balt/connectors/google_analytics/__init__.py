"""Google Analytics source connector: public imports for the ``google_analytics`` package.

``schemas.py`` holds the fixed stream declarations and ``connector.py`` the
implementation; this package initializer only re-exports the public names.
"""

from balt.connectors.google_analytics.connector import (
    GoogleAnalyticsConnector,
    GoogleAnalyticsSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.google_analytics.schemas import (
    ACTIVE_USERS_SCHEMA,
    ACTIVE_USERS_SPEC,
    EVENTS_SCHEMA,
    EVENTS_SPEC,
    SESSIONS_SCHEMA,
    SESSIONS_SPEC,
)

__all__ = [
    "ACTIVE_USERS_SCHEMA",
    "ACTIVE_USERS_SPEC",
    "EVENTS_SCHEMA",
    "EVENTS_SPEC",
    "GoogleAnalyticsConnector",
    "GoogleAnalyticsSettings",
    "SESSIONS_SCHEMA",
    "SESSIONS_SPEC",
    "Transport",
    "TransportResponse",
]
