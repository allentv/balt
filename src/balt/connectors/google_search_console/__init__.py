"""Google Search Console source connector: public imports for the package.

The implementation lives in ``connector.py`` and the fixed declarations in
``schemas.py``; this package initializer only re-exports the public names, so
core stays pyarrow-only and HTTP stays on the standard library.
"""

from balt.connectors.google_search_console.connector import (
    GoogleSearchConsoleConnector,
    GoogleSearchConsoleSettings,
)
from balt.connectors.google_search_console.schemas import (
    SEARCH_ANALYTICS_SCHEMA,
    SEARCH_ANALYTICS_SPEC,
)

__all__ = [
    "SEARCH_ANALYTICS_SCHEMA",
    "SEARCH_ANALYTICS_SPEC",
    "GoogleSearchConsoleConnector",
    "GoogleSearchConsoleSettings",
]
