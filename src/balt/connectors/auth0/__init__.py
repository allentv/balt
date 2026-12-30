"""Auth0 source connector: public imports for the ``auth0`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this package initializer only re-exports the
public names, keeping HTTP on the standard library and the surface area small.
"""

from balt.connectors.auth0.connector import (
    Auth0APIError,
    Auth0Connector,
    Auth0Settings,
    Auth0Stream,
    Transport,
)
from balt.connectors.auth0.schemas import (
    LOGS_SCHEMA,
    LOGS_SPEC,
    USERS_SCHEMA,
    USERS_SPEC,
)

__all__ = [
    "LOGS_SCHEMA",
    "LOGS_SPEC",
    "USERS_SCHEMA",
    "USERS_SPEC",
    "Auth0APIError",
    "Auth0Connector",
    "Auth0Settings",
    "Auth0Stream",
    "Transport",
]
