"""SendGrid source connector: public imports for the ``sendgrid`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.sendgrid.connector import (
    SendGridAPIError,
    SendGridConnector,
    SendGridSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.sendgrid.schemas import (
    BOUNCES_SCHEMA,
    BOUNCES_SPEC,
    MESSAGES_SCHEMA,
    MESSAGES_SPEC,
    STATS_SCHEMA,
    STATS_SPEC,
)

__all__ = [
    "BOUNCES_SCHEMA",
    "BOUNCES_SPEC",
    "MESSAGES_SCHEMA",
    "MESSAGES_SPEC",
    "STATS_SCHEMA",
    "STATS_SPEC",
    "SendGridAPIError",
    "SendGridConnector",
    "SendGridSettings",
    "Transport",
    "TransportResponse",
]
