"""Workday source connector: public imports for the ``workday`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.workday.connector import (
    Transport,
    TransportResponse,
    WorkdayAPIError,
    WorkdayConnector,
    WorkdaySettings,
)
from balt.connectors.workday.schemas import (
    WORKERS_SCHEMA,
    WORKERS_SPEC,
)

__all__ = [
    "WORKERS_SCHEMA",
    "WORKERS_SPEC",
    "Transport",
    "TransportResponse",
    "WorkdayAPIError",
    "WorkdayConnector",
    "WorkdaySettings",
]
