"""Intercom source connector: public imports for the ``intercom`` package.

The implementation lives in ``connector.py`` and the fixed stream
declaration in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.intercom.connector import IntercomConnector, IntercomSettings
from balt.connectors.intercom.schemas import CONVERSATIONS_SCHEMA, CONVERSATIONS_SPEC

__all__ = [
    "CONVERSATIONS_SCHEMA",
    "CONVERSATIONS_SPEC",
    "IntercomConnector",
    "IntercomSettings",
]
