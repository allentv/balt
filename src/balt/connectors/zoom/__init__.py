"""Zoom source connector: public imports for the ``zoom`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.zoom.connector import (
    Transport,
    TransportResponse,
    ZoomConnector,
    ZoomSettings,
)
from balt.connectors.zoom.schemas import (
    ZOOM_MEETINGS_SPEC,
    ZOOM_RECORDINGS_SPEC,
    ZOOM_USERS_SPEC,
)

__all__ = [
    "ZOOM_MEETINGS_SPEC",
    "ZOOM_RECORDINGS_SPEC",
    "ZOOM_USERS_SPEC",
    "Transport",
    "TransportResponse",
    "ZoomConnector",
    "ZoomSettings",
]
