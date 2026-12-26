"""Fixed stream declarations for the Statsig connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

JSON-valued source fields (``tags``, ``rules``, ``defaultValue``,
``changes``, ``targetAppIDs``) are declared as string columns and
serialized to canonical JSON (sorted keys, compact separators) by the
connector.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "AUDIT_LOGS_SCHEMA",
    "AUDIT_LOGS_SPEC",
    "CONFIGS_SCHEMA",
    "CONFIGS_SPEC",
    "GATES_SCHEMA",
    "GATES_SPEC",
]

#: Fixed projection of a Statsig feature gate (``GET /console/v1/gates``):
#: declared columns only; undeclared source fields (``permalink``,
#: ``targetApps``, ``holdoutIDs``, ``checksPerHour``, …) are dropped.
GATES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("id_type", pa.string()),
        pa.field("tags", pa.string()),
        pa.field("rules", pa.string()),
        pa.field("creator_id", pa.string()),
        pa.field("creator_name", pa.string()),
        pa.field("last_modifier_id", pa.string()),
        pa.field("last_modifier_name", pa.string()),
        pa.field("version", pa.int64()),
        pa.field("created_time", pa.timestamp("us", tz="UTC")),
        pa.field("last_modified_time", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: Fixed projection of a Statsig dynamic config
#: (``GET /console/v1/dynamic_configs``): the gate columns plus the
#: ``defaultValue`` fallback as a canonical-JSON string column.
CONFIGS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("id_type", pa.string()),
        pa.field("default_value", pa.string()),
        pa.field("tags", pa.string()),
        pa.field("rules", pa.string()),
        pa.field("creator_id", pa.string()),
        pa.field("creator_name", pa.string()),
        pa.field("last_modifier_id", pa.string()),
        pa.field("last_modifier_name", pa.string()),
        pa.field("version", pa.int64()),
        pa.field("created_time", pa.timestamp("us", tz="UTC")),
        pa.field("last_modified_time", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: Fixed projection of a Statsig console audit entry
#: (``GET /console/v1/audit_logs``); ``event_time`` is derived from the
#: entry's ``date`` + ``time`` strings (parsed as UTC) and ``event_date``
#: from ``event_time``.
AUDIT_LOGS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("change_log", pa.string()),
        pa.field("action_type", pa.string()),
        pa.field("updated_by", pa.string()),
        pa.field("updated_by_user_id", pa.string()),
        pa.field("modifier_email", pa.string()),
        pa.field("changes", pa.string()),
        pa.field("tags", pa.string()),
        pa.field("target_app_ids", pa.string()),
        pa.field("event_time", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``gates`` stream: windowed on the effective change time
#: (``lastModifiedTime ?? createdTime``), partitioned by ``event_date``.
GATES_SPEC = StreamSpec(
    name="gates",
    schema=GATES_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("id",),
    partition_by=("event_date",),
)

#: The ``configs`` stream: same window rule and load shape as ``gates``.
CONFIGS_SPEC = StreamSpec(
    name="configs",
    schema=CONFIGS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("id",),
    partition_by=("event_date",),
)

#: The ``audit_logs`` stream: windowed on the reconstructed ``event_time``,
#: partitioned by ``event_date``.
AUDIT_LOGS_SPEC = StreamSpec(
    name="audit_logs",
    schema=AUDIT_LOGS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("id",),
    partition_by=("event_date",),
)
