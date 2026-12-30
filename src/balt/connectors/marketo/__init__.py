"""Marketo source connector: public imports for the ``marketo`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.marketo.connector import (
    MarketoApiError,
    MarketoConnector,
    MarketoSettings,
    Transport,
)
from balt.connectors.marketo.schemas import (
    ACTIVITIES_SCHEMA,
    ACTIVITIES_SPEC,
    ACTIVITY_FIELDS,
    LEAD_FIELDS,
    LEADS_SCHEMA,
    LEADS_SPEC,
)

__all__ = [
    "ACTIVITIES_SCHEMA",
    "ACTIVITIES_SPEC",
    "ACTIVITY_FIELDS",
    "LEADS_SCHEMA",
    "LEADS_SPEC",
    "LEAD_FIELDS",
    "MarketoApiError",
    "MarketoConnector",
    "MarketoSettings",
    "Transport",
]
