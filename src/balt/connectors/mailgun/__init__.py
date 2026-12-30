"""Mailgun source connector: public imports for the ``mailgun`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.mailgun.connector import (
    MailgunAPIError,
    MailgunConnector,
    MailgunSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.mailgun.schemas import (
    EVENTS_SCHEMA,
    EVENTS_SPEC,
    MESSAGES_SCHEMA,
    MESSAGES_SPEC,
)

__all__ = [
    "EVENTS_SCHEMA",
    "EVENTS_SPEC",
    "MESSAGES_SCHEMA",
    "MESSAGES_SPEC",
    "MailgunAPIError",
    "MailgunConnector",
    "MailgunSettings",
    "Transport",
    "TransportResponse",
]
