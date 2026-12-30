"""Amplitude source connector: public imports for the ``amplitude`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.amplitude.connector import (
    AmplitudeConnector,
    AmplitudeSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.amplitude.schemas import (
    EVENTS_SCHEMA,
    EVENTS_SPEC,
)

__all__ = [
    "EVENTS_SCHEMA",
    "EVENTS_SPEC",
    "AmplitudeConnector",
    "AmplitudeSettings",
    "Transport",
    "TransportResponse",
]
