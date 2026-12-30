"""Fixed stream declarations for the PostHog connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["ACTIVE_USERS_SCHEMA", "ACTIVE_USERS_SPEC", "EVENTS_SCHEMA", "EVENTS_SPEC"]

#: Raw PostHog events windowed to ``[start, end)``; ``event_date`` is derived
#: from ``timestamp`` (UTC) and ``session_id`` is NULL without ``$session_id``.
EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_date", pa.date32()),
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("uuid", pa.string()),
        pa.field("event", pa.string()),
        pa.field("distinct_id", pa.string()),
        pa.field("session_id", pa.string()),
        pa.field("properties", pa.string()),
    ]
)

EVENTS_SPEC = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: Daily distinct-user counts; a day row is emitted only when its UTC midnight
#: lies inside the extraction window (see README "Window mapping").
ACTIVE_USERS_SCHEMA = pa.schema(
    [
        pa.field("event_date", pa.date32()),
        pa.field("active_users", pa.int64()),
    ]
)

ACTIVE_USERS_SPEC = StreamSpec(
    name="active_users",
    schema=ACTIVE_USERS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
