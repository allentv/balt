"""Segment source connector: public imports for the ``segment`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.segment.connector import (
    SegmentAPIError,
    SegmentConnector,
    SegmentSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.segment.schemas import (
    TRACKING_PLAN_RULES_SCHEMA,
    TRACKING_PLAN_RULES_SPEC,
    TRACKING_PLANS_SCHEMA,
    TRACKING_PLANS_SPEC,
    rules_stream_spec,
)

__all__ = [
    "TRACKING_PLAN_RULES_SCHEMA",
    "TRACKING_PLAN_RULES_SPEC",
    "TRACKING_PLANS_SCHEMA",
    "TRACKING_PLANS_SPEC",
    "SegmentAPIError",
    "SegmentConnector",
    "SegmentSettings",
    "Transport",
    "TransportResponse",
    "rules_stream_spec",
]
