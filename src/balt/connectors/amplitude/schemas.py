"""Fixed stream declarations for the Amplitude connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Column order follows the Export API record shape: the two upload-keyed
timestamps first, then the identity/property columns, with ``event_date``
derived from ``server_upload_time`` as the partition column.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["EVENTS_SCHEMA", "EVENTS_SPEC"]

EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_time", pa.timestamp("us", tz="UTC")),
        pa.field("server_upload_time", pa.timestamp("us", tz="UTC")),
        pa.field("event_name", pa.string()),
        pa.field("user_id", pa.string()),
        pa.field("device_id", pa.string()),
        pa.field("uuid", pa.string()),
        pa.field("session_id", pa.int64()),
        pa.field("platform", pa.string()),
        pa.field("event_properties", pa.string()),
        pa.field("user_properties", pa.string()),
        pa.field("insert_id", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

EVENTS_SPEC = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
