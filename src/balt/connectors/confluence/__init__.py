"""Confluence source connector: public imports for the ``confluence`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.confluence.connector import (
    ConfluenceConnector,
    ConfluenceSettings,
    ConfluenceStream,
    Transport,
)
from balt.connectors.confluence.schemas import (
    BLOGPOSTS_SCHEMA,
    BLOGPOSTS_SPEC,
    PAGES_SCHEMA,
    PAGES_SPEC,
    SPACES_SCHEMA,
    SPACES_SPEC,
)

__all__ = [
    "BLOGPOSTS_SCHEMA",
    "BLOGPOSTS_SPEC",
    "PAGES_SCHEMA",
    "PAGES_SPEC",
    "SPACES_SCHEMA",
    "SPACES_SPEC",
    "ConfluenceConnector",
    "ConfluenceSettings",
    "ConfluenceStream",
    "Transport",
]
