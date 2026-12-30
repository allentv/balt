"""ServiceNow source connector: public imports for the ``servicenow`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this package initializer only re-exports the
public names, so core stays pyarrow-only and HTTP stays on the standard
library.
"""

from balt.connectors.servicenow.connector import (
    ServiceNowAPIError,
    ServiceNowConnector,
    ServiceNowSettings,
    Transport,
)
from balt.connectors.servicenow.schemas import (
    CHANGE_REQUEST_SCHEMA,
    CHANGE_REQUEST_SPEC,
    INCIDENT_SCHEMA,
    INCIDENT_SPEC,
    SYS_USER_SCHEMA,
    SYS_USER_SPEC,
)

__all__ = [
    "CHANGE_REQUEST_SCHEMA",
    "CHANGE_REQUEST_SPEC",
    "INCIDENT_SCHEMA",
    "INCIDENT_SPEC",
    "SYS_USER_SCHEMA",
    "SYS_USER_SPEC",
    "ServiceNowAPIError",
    "ServiceNowConnector",
    "ServiceNowSettings",
    "Transport",
]
