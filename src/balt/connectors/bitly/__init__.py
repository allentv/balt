"""Bitly source connector: public imports for the ``bitly`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.bitly.connector import (
    BitlyConnector,
    BitlySettings,
    Transport,
)
from balt.connectors.bitly.schemas import (
    CLICKS_SCHEMA,
    CLICKS_SPEC,
    LINKS_SCHEMA,
    LINKS_SPEC,
)

__all__ = [
    "CLICKS_SCHEMA",
    "CLICKS_SPEC",
    "LINKS_SCHEMA",
    "LINKS_SPEC",
    "BitlyConnector",
    "BitlySettings",
    "Transport",
]
