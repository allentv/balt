"""Fixed stream declarations for the Gong connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["CALLS_SCHEMA", "CALLS_SPEC"]

CALLS_SCHEMA = pa.schema(
    [
        pa.field("call_id", pa.string()),
        pa.field("title", pa.string()),
        pa.field("started", pa.timestamp("us", tz="UTC")),
        pa.field("scheduled", pa.timestamp("us", tz="UTC")),
        pa.field("duration_seconds", pa.int64()),
        pa.field("primary_user_id", pa.string()),
        pa.field("direction", pa.string()),
        pa.field("system", pa.string()),
        pa.field("scope", pa.string()),
        pa.field("media", pa.string()),
        pa.field("language", pa.string()),
        pa.field("workspace_id", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

CALLS_SPEC = StreamSpec(
    name="calls",
    schema=CALLS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
