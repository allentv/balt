"""Dbt source connector: public imports for the ``dbt`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this package initializer only re-exports the
public names, so core stays pyarrow-only and artifact reading stays on the
standard library.
"""

from balt.connectors.dbt.connector import DbtConnector, DbtSettings
from balt.connectors.dbt.schemas import (
    MODELS_SCHEMA,
    MODELS_SPEC,
    RUNS_SCHEMA,
    RUNS_SPEC,
)

__all__ = [
    "MODELS_SCHEMA",
    "MODELS_SPEC",
    "RUNS_SCHEMA",
    "RUNS_SPEC",
    "DbtConnector",
    "DbtSettings",
]
