"""Google Play Console source connector: public imports for the ``google_play_console`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.google_play_console.connector import (
    GooglePlayConsoleApiError,
    GooglePlayConsoleConnector,
    GooglePlayConsoleSettings,
    GooglePlayConsoleStream,
    Transport,
)
from balt.connectors.google_play_console.schemas import (
    ANR_RATE_SCHEMA,
    ANR_RATE_SPEC,
    CRASH_RATE_SCHEMA,
    CRASH_RATE_SPEC,
)

__all__ = [
    "ANR_RATE_SCHEMA",
    "ANR_RATE_SPEC",
    "CRASH_RATE_SCHEMA",
    "CRASH_RATE_SPEC",
    "GooglePlayConsoleApiError",
    "GooglePlayConsoleConnector",
    "GooglePlayConsoleSettings",
    "GooglePlayConsoleStream",
    "Transport",
]
