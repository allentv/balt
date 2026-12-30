"""Fixed stream declarations for the LaunchDarkly connector.

Schemas are module-level and explicit — never introspected from the account —
with ``tz="UTC"`` on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

All three streams are fully nullable: a declared column absent from only some
records of a page emits NULL for those rows (JSON-absent ≡ SQL NULL).
Environment SDK keys (``apiKey``, ``mobileKey``) are deliberately not declared:
they are credentials and must never leave the API response path.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "AUDIT_LOGS_SCHEMA",
    "AUDIT_LOGS_SPEC",
    "ENVIRONMENTS_SCHEMA",
    "ENVIRONMENTS_SPEC",
    "FLAGS_SCHEMA",
    "FLAGS_SPEC",
]

#: Fixed projection of a LaunchDarkly feature flag (documented sample
#: representation) plus the derived ``event_date`` partition column. The
#: list endpoint exposes no modification timestamp, so the stream windows on
#: the immutable ``creationDate`` (epoch milliseconds -> ``creation_date``);
#: flag *modifications* live in ``audit_events``.
FLAGS_SCHEMA = pa.schema(
    [
        pa.field("key", pa.string()),
        pa.field("name", pa.string()),
        pa.field("description", pa.string()),
        pa.field("kind", pa.string()),
        pa.field("creation_date", pa.timestamp("us", tz="UTC")),
        pa.field("tags", pa.string()),
        pa.field("variations", pa.string()),
        pa.field("defaults", pa.string()),
        pa.field("environments", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``flags`` stream: windowed on the flag's ``creationDate``, partitioned
#: by the derived ``event_date`` with the default ``overwrite_partition`` mode.
FLAGS_SPEC = StreamSpec(
    name="flags",
    schema=FLAGS_SCHEMA,
    primary_key=("key",),
    partition_by=("event_date",),
)

#: Fixed projection of a LaunchDarkly environment. The ``Environment`` schema
#: carries no timestamp field of any kind, so the window comes from the audit
#: log: ``changed_at`` is the latest in-window audit event time for the
#: environment's own resource (see design.md Decision 6). SDK keys
#: (``apiKey``, ``mobileKey``) are excluded by design.
ENVIRONMENTS_SCHEMA = pa.schema(
    [
        pa.field("key", pa.string()),
        pa.field("name", pa.string()),
        pa.field("changed_at", pa.timestamp("us", tz="UTC")),
        pa.field("color", pa.string()),
        pa.field("default_ttl", pa.int64()),
        pa.field("secure_mode", pa.bool_()),
        pa.field("default_track_events", pa.bool_()),
        pa.field("require_comments", pa.bool_()),
        pa.field("confirm_changes", pa.bool_()),
        pa.field("critical", pa.bool_()),
        pa.field("tags", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``environments`` stream: windowed on the audit-correlated
#: ``changed_at``, partitioned by the derived ``event_date``.
ENVIRONMENTS_SPEC = StreamSpec(
    name="environments",
    schema=ENVIRONMENTS_SCHEMA,
    primary_key=("key",),
    partition_by=("event_date",),
)

#: Fixed projection of a LaunchDarkly audit-log entry
#: (``AuditLogEntryListingRep``) plus the derived ``event_date`` partition
#: column. JSON-valued columns (``target_resources``, ``accesses``) serialize
#: to canonical JSON so byte-identical reruns hold for nested payloads.
AUDIT_LOGS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("date", pa.timestamp("us", tz="UTC")),
        pa.field("kind", pa.string()),
        pa.field("name", pa.string()),
        pa.field("description", pa.string()),
        pa.field("short_description", pa.string()),
        pa.field("comment", pa.string()),
        pa.field("title", pa.string()),
        pa.field("title_verb", pa.string()),
        pa.field("member_id", pa.string()),
        pa.field("member_email", pa.string()),
        pa.field("token_id", pa.string()),
        pa.field("token_name", pa.string()),
        pa.field("target_name", pa.string()),
        pa.field("target_resources", pa.string()),
        pa.field("accesses", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``audit_events`` stream: windowed on the entry's ``date``, partitioned
#: by the derived ``event_date``.
AUDIT_LOGS_SPEC = StreamSpec(
    name="audit_events",
    schema=AUDIT_LOGS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)
