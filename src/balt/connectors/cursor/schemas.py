"""Fixed stream declarations for the Cursor connector.

Schemas are module-level and explicit — never introspected from the team —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Both streams are fully nullable: a declared column absent from only some
records of a page emits NULL for those rows (JSON-absent ≡ SQL NULL).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "AUDIT_LOGS_SCHEMA",
    "AUDIT_LOGS_SPEC",
    "DAILY_USAGE_SCHEMA",
    "DAILY_USAGE_SPEC",
]

#: Fixed projection of one ``POST /teams/daily-usage-data`` member-day row
#: (documented ``data[]`` fields) plus the derived ``event_date`` column.
DAILY_USAGE_SCHEMA = pa.schema(
    [
        pa.field("user_id", pa.int64()),
        pa.field("email", pa.string()),
        pa.field("is_active", pa.bool_()),
        pa.field("date", pa.timestamp("us", tz="UTC")),
        pa.field("total_lines_added", pa.int64()),
        pa.field("total_accepts", pa.int64()),
        pa.field("composer_requests", pa.int64()),
        pa.field("chat_requests", pa.int64()),
        pa.field("agent_requests", pa.int64()),
        pa.field("cmdk_usages", pa.int64()),
        pa.field("subscription_included_reqs", pa.int64()),
        pa.field("api_key_reqs", pa.int64()),
        pa.field("usage_based_reqs", pa.int64()),
        pa.field("bugbot_usages", pa.int64()),
        pa.field("most_used_model", pa.string()),
        pa.field("apply_most_used_extension", pa.string()),
        pa.field("tab_most_used_extension", pa.string()),
        pa.field("client_version", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``daily_usage`` stream: windowed on the immutable ``date`` (epoch ms,
#: one fixed UTC day per row) and partitioned by the derived ``event_date``.
DAILY_USAGE_SPEC = StreamSpec(
    name="daily_usage",
    schema=DAILY_USAGE_SCHEMA,
    partition_by=("event_date",),
)

#: Fixed projection of one ``GET /teams/audit-logs`` event (documented
#: ``events[]`` fields) plus the derived ``event_date`` partition column.
AUDIT_LOGS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string()),
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("user_email", pa.string()),
        pa.field("event_type", pa.string()),
        pa.field("application_type", pa.string()),
        pa.field("ip_address", pa.string()),
        pa.field("event_data", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``audit_logs`` stream: windowed on the immutable event ``timestamp``
#: and partitioned by the derived ``event_date``.
AUDIT_LOGS_SPEC = StreamSpec(
    name="audit_logs",
    schema=AUDIT_LOGS_SCHEMA,
    partition_by=("event_date",),
)
