"""Bounded Arrow Loading Transport (balt) — a thin Apache 2.0 connector contract
for loading external sources into Iceberg, Delta Lake, or object-storage files
from existing orchestrators, with no separate control-plane server.

Re-exports the core contract only. Destination writers (``balt.writers``) and the
CLI helper are deliberately not imported here so ``import balt`` needs nothing
beyond pyarrow.
"""

from importlib.metadata import version as _dist_version

from balt.contracts import (
    ArrowStreamExportable,
    Connector,
    ExtractResult,
    ExtractWindow,
    StreamSpec,
    WriteMode,
    as_batch_reader,
    to_table,
)

__all__ = [
    "ArrowStreamExportable",
    "Connector",
    "ExtractResult",
    "ExtractWindow",
    "StreamSpec",
    "WriteMode",
    "as_batch_reader",
    "to_table",
]

__version__ = _dist_version("balt-etl")
