"""Fixed stream declarations for the SendGrid connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field and a derived/partition key column so
the default ``overwrite_partition`` write mode keeps window re-extraction
idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "BOUNCES_SCHEMA",
    "BOUNCES_SPEC",
    "MESSAGES_SCHEMA",
    "MESSAGES_SPEC",
    "STATS_SCHEMA",
    "STATS_SPEC",
]

#: ``GET /v3/messages`` (Email Activity): one row per message, windowed on
#: ``last_event_time`` with a derived UTC ``event_date`` partition column.
MESSAGES_SCHEMA = pa.schema(
    [
        pa.field("msg_id", pa.string()),
        pa.field("from_email", pa.string()),
        pa.field("to_email", pa.string()),
        pa.field("subject", pa.string()),
        pa.field("status", pa.string()),
        pa.field("opens_count", pa.int64()),
        pa.field("clicks_count", pa.int64()),
        pa.field("last_event_time", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

MESSAGES_SPEC = StreamSpec(
    name="messages",
    schema=MESSAGES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: Declared ``stats[0].metrics`` columns flattened onto each day row.
STATS_METRIC_COLUMNS: tuple[str, ...] = (
    "requests",
    "processed",
    "delivered",
    "opens",
    "unique_opens",
    "clicks",
    "unique_clicks",
    "bounces",
    "blocks",
    "deferred",
    "invalid_emails",
    "spam_reports",
    "unsubscribes",
)

#: ``GET /v3/stats`` (aggregated_by=day): one row per UTC day, partitioned on
#: the ``date`` column itself (the window's partition key).
STATS_SCHEMA = pa.schema(
    [
        pa.field("date", pa.date32()),
        *(pa.field(metric, pa.int64()) for metric in STATS_METRIC_COLUMNS),
    ]
)

STATS_SPEC = StreamSpec(
    name="stats",
    schema=STATS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("date",),
)

#: ``GET /v3/suppression/bounces``: one row per bounce, windowed on the
#: epoch-second ``created`` field with a derived UTC ``event_date`` column.
BOUNCES_SCHEMA = pa.schema(
    [
        pa.field("email", pa.string()),
        pa.field("reason", pa.string()),
        pa.field("status", pa.string()),
        pa.field("created", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

BOUNCES_SPEC = StreamSpec(
    name="bounces",
    schema=BOUNCES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
