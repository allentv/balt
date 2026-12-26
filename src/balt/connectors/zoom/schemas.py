"""Fixed stream declarations for the Zoom connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Field lists mirror the Zoom REST API objects documented in design.md: users
from ``GET /users``, meeting definitions from ``GET /users/{userId}/meetings``
(plus ``user_id``, the enumerated account user whose endpoint returned the
meeting), and one row per ``recording_files[]`` entry from
``GET /users/{userId}/recordings`` flattened with its parent meeting context.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "ZOOM_MEETINGS_SCHEMA",
    "ZOOM_MEETINGS_SPEC",
    "ZOOM_RECORDINGS_SCHEMA",
    "ZOOM_RECORDINGS_SPEC",
    "ZOOM_USERS_SCHEMA",
    "ZOOM_USERS_SPEC",
]

ZOOM_USERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("email", pa.string()),
        pa.field("first_name", pa.string()),
        pa.field("last_name", pa.string()),
        pa.field("type", pa.int64()),
        pa.field("status", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),  # window column
        pa.field("last_login_time", pa.timestamp("us", tz="UTC")),
        pa.field("timezone", pa.string()),
        pa.field("dept", pa.string()),
        pa.field("event_date", pa.date32()),  # derived: UTC date of created_at
    ]
)

ZOOM_USERS_SPEC = StreamSpec(
    name="users",
    schema=ZOOM_USERS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

ZOOM_MEETINGS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("user_id", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),  # window column
        pa.field("topic", pa.string()),
        pa.field("agenda", pa.string()),
        pa.field("duration", pa.int64()),
        pa.field("start_time", pa.timestamp("us", tz="UTC")),
        pa.field("type", pa.int64()),
        pa.field("join_url", pa.string()),
        pa.field("host_id", pa.string()),
        pa.field("timezone", pa.string()),
        pa.field("event_date", pa.date32()),  # derived: UTC date of created_at
    ]
)

ZOOM_MEETINGS_SPEC = StreamSpec(
    name="meetings",
    schema=ZOOM_MEETINGS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

ZOOM_RECORDINGS_SCHEMA = pa.schema(
    [
        pa.field("uuid", pa.string()),
        pa.field("meeting_id", pa.string()),
        pa.field("host_id", pa.string()),
        pa.field("topic", pa.string()),
        pa.field("start_time", pa.timestamp("us", tz="UTC")),
        pa.field("duration", pa.int64()),
        pa.field("recording_start", pa.timestamp("us", tz="UTC")),  # window column
        pa.field("recording_end", pa.timestamp("us", tz="UTC")),
        pa.field("recording_type", pa.string()),
        pa.field("file_type", pa.string()),
        pa.field("file_size", pa.int64()),
        pa.field("status", pa.string()),
        pa.field("play_url", pa.string()),
        pa.field("download_url", pa.string()),
        pa.field("event_date", pa.date32()),  # derived: UTC date of recording_start
    ]
)

ZOOM_RECORDINGS_SPEC = StreamSpec(
    name="recordings",
    schema=ZOOM_RECORDINGS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
