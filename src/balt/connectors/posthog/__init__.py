"""PostHog source connector: public imports for the ``posthog`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.posthog.connector import (
    PostHogApiError,
    PostHogConnector,
    PostHogSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.posthog.schemas import (
    ACTIVE_USERS_SCHEMA,
    ACTIVE_USERS_SPEC,
    EVENTS_SCHEMA,
    EVENTS_SPEC,
)

__all__ = [
    "ACTIVE_USERS_SCHEMA",
    "ACTIVE_USERS_SPEC",
    "EVENTS_SCHEMA",
    "EVENTS_SPEC",
    "PostHogApiError",
    "PostHogConnector",
    "PostHogSettings",
    "Transport",
    "TransportResponse",
]
