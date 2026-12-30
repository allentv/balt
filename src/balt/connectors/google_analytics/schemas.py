"""Fixed stream declarations for the Google Analytics connector.

Schemas are module-level and explicit — never introspected from the source —
with ``event_date`` (the UTC ``date32`` of the reported GA4 day) as the
partition column and the default ``overwrite_partition`` write mode keyed on it
so window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

The three streams mirror the native ``runReport`` dimension/metric
combinations of the GA4 Data API: daily event counts, daily session totals,
and daily active/new users.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "ACTIVE_USERS_SCHEMA",
    "ACTIVE_USERS_SPEC",
    "EVENTS_SCHEMA",
    "EVENTS_SPEC",
    "SESSIONS_SCHEMA",
    "SESSIONS_SPEC",
]

EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_date", pa.date32()),
        pa.field("event_name", pa.string()),
        pa.field("event_count", pa.int64()),
    ]
)

EVENTS_SPEC = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,
    partition_by=("event_date",),
)

SESSIONS_SCHEMA = pa.schema(
    [
        pa.field("event_date", pa.date32()),
        pa.field("sessions", pa.int64()),
        pa.field("screen_page_views", pa.int64()),
    ]
)

SESSIONS_SPEC = StreamSpec(
    name="sessions",
    schema=SESSIONS_SCHEMA,
    partition_by=("event_date",),
)

ACTIVE_USERS_SCHEMA = pa.schema(
    [
        pa.field("event_date", pa.date32()),
        pa.field("active_users", pa.int64()),
        pa.field("new_users", pa.int64()),
    ]
)

ACTIVE_USERS_SPEC = StreamSpec(
    name="active_users",
    schema=ACTIVE_USERS_SCHEMA,
    partition_by=("event_date",),
)
