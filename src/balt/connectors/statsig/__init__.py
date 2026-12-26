"""Statsig source connector: public imports for the ``statsig`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.statsig.connector import (
    StatsigConnector,
    StatsigSettings,
    Transport,
    TransportResponse,
)
from balt.connectors.statsig.schemas import (
    AUDIT_LOGS_SCHEMA,
    AUDIT_LOGS_SPEC,
    CONFIGS_SCHEMA,
    CONFIGS_SPEC,
    GATES_SCHEMA,
    GATES_SPEC,
)

__all__ = [
    "AUDIT_LOGS_SCHEMA",
    "AUDIT_LOGS_SPEC",
    "CONFIGS_SCHEMA",
    "CONFIGS_SPEC",
    "GATES_SCHEMA",
    "GATES_SPEC",
    "StatsigConnector",
    "StatsigSettings",
    "Transport",
    "TransportResponse",
]
