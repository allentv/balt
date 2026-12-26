"""AppsFlyer source connector: public imports for the ``appsflyer`` package.

``schemas.py`` holds the fixed schemas and ``connector.py`` the implementation;
this package initializer only re-exports the public names.
"""

from balt.connectors.appsflyer.connector import (
    AppsflyerConnector,
    AppsflyerSettings,
    Transport,
)
from balt.connectors.appsflyer.schemas import (
    AGGREGATES_SCHEMA,
    AGGREGATES_SPEC,
    INSTALLS_SCHEMA,
    INSTALLS_SPEC,
)

__all__ = [
    "AGGREGATES_SCHEMA",
    "AGGREGATES_SPEC",
    "INSTALLS_SCHEMA",
    "INSTALLS_SPEC",
    "AppsflyerConnector",
    "AppsflyerSettings",
    "Transport",
]
