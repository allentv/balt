"""Fixed stream declarations for the Mailgun connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["EVENTS_SCHEMA", "EVENTS_SPEC", "MESSAGES_SCHEMA", "MESSAGES_SPEC"]

#: ``GET /v3/{domain}/events`` projected onto the declared columns;
#: ``timestamp`` is the event's fractional epoch seconds, ``tags`` holds the
#: event's tags as a compact JSON array string.
EVENTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("event", pa.string()),
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("recipient", pa.string()),
        pa.field("from_address", pa.string()),
        pa.field("subject", pa.string()),
        pa.field("severity", pa.string()),
        pa.field("tags", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

EVENTS_SPEC = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: ``GET /v3/{domain}/messages`` projected onto the declared columns;
#: ``timestamp`` is the stored message's fractional epoch seconds and
#: ``storage_url`` is the stored-content URL (carried, never fetched).
MESSAGES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("event", pa.string()),
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("recipient", pa.string()),
        pa.field("from_address", pa.string()),
        pa.field("subject", pa.string()),
        pa.field("method", pa.string()),
        pa.field("severity", pa.string()),
        pa.field("storage_url", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

MESSAGES_SPEC = StreamSpec(
    name="messages",
    schema=MESSAGES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
