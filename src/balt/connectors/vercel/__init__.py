"""Vercel source connector: public imports for the ``vercel`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.vercel.connector import (
    Transport,
    TransportResponse,
    VercelAPIError,
    VercelConnector,
    VercelSettings,
)
from balt.connectors.vercel.schemas import (
    DEPLOYMENTS_SCHEMA,
    DEPLOYMENTS_SPEC,
    PROJECTS_SCHEMA,
    PROJECTS_SPEC,
)

__all__ = [
    "DEPLOYMENTS_SCHEMA",
    "DEPLOYMENTS_SPEC",
    "PROJECTS_SCHEMA",
    "PROJECTS_SPEC",
    "Transport",
    "TransportResponse",
    "VercelAPIError",
    "VercelConnector",
    "VercelSettings",
]
