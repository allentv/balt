"""Fixed stream schemas for the OneSignal connector.

Two module-level frozen ``StreamSpec`` constants — declared explicitly and
never introspected from the API (the postgres/google_play_console house
pattern). Both streams derive ``event_date`` (``date32``) from their window
timestamp, declare ``partition_by=("event_date",)``, and default to
``write_mode="overwrite_partition"`` so windowed reruns and backfills stay
idempotent. Every timestamp field is ``tz="UTC"`` (enforced by ``StreamSpec``
at construction).

``DEVICES_CSV_COLUMNS`` lists the declared columns read from the asynchronous
CSV export by header label; the derived ``event_date`` is never a CSV column.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "DEVICES_CSV_COLUMNS",
    "DEVICES_SCHEMA",
    "DEVICES_SPEC",
    "NOTIFICATIONS_SCHEMA",
    "NOTIFICATIONS_SPEC",
]

#: Declared columns projected from the export CSV by header label, in schema
#: order (the derived ``event_date`` is appended at parse time).
DEVICES_CSV_COLUMNS: tuple[str, ...] = (
    "id",
    "identifier",
    "device_type",
    "device_model",
    "device_os",
    "language",
    "session_count",
    "playtime",
    "last_active",
    "created_at",
    "tags",
    "invalid_identifier",
)

DEVICES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("identifier", pa.string()),
        pa.field("device_type", pa.int32()),
        pa.field("device_model", pa.string()),
        pa.field("device_os", pa.string()),
        pa.field("language", pa.string()),
        pa.field("session_count", pa.int64()),
        pa.field("playtime", pa.int64()),
        pa.field("last_active", pa.timestamp("us", tz="UTC")),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("tags", pa.string()),
        pa.field("invalid_identifier", pa.bool_()),
    ]
)

#: Subscriptions/devices from ``POST /players/csv_export`` (window key:
#: ``created_at``).
DEVICES_SPEC = StreamSpec(
    name="devices",
    schema=DEVICES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

NOTIFICATIONS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("title", pa.string()),
        pa.field("body", pa.string()),
        pa.field("send_after", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("queued_at", pa.timestamp("us", tz="UTC")),
        pa.field("successful", pa.int64()),
        pa.field("failed", pa.int64()),
        pa.field("errored", pa.int64()),
        pa.field("clicked", pa.int64()),
    ]
)

#: Messages from ``GET /notifications`` (window key: ``send_after``).
NOTIFICATIONS_SPEC = StreamSpec(
    name="notifications",
    schema=NOTIFICATIONS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
