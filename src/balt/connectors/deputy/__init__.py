"""Deputy source connector: public imports for the ``deputy`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.deputy.connector import (
    DeputyConnector,
    DeputySettings,
    Transport,
    TransportResponse,
)
from balt.connectors.deputy.schemas import (
    EMPLOYEES_SCHEMA,
    EMPLOYEES_SPEC,
    LEAVE_SCHEMA,
    LEAVE_SPEC,
    TIMESHEETS_SCHEMA,
    TIMESHEETS_SPEC,
)

__all__ = [
    "EMPLOYEES_SCHEMA",
    "EMPLOYEES_SPEC",
    "LEAVE_SCHEMA",
    "LEAVE_SPEC",
    "TIMESHEETS_SCHEMA",
    "TIMESHEETS_SPEC",
    "DeputyConnector",
    "DeputySettings",
    "Transport",
    "TransportResponse",
]
