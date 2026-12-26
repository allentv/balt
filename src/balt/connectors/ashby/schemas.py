"""Fixed stream declarations for the Ashby connector.

Schemas are module-level and explicit — never introspected from the API —
with tz="UTC" on every timestamp field (parsed from Ashby's ISO-8601
``createdAt``/``updatedAt`` values), string UUID ids, the nested
``interviewEvents`` array preserved as a deterministic JSON string column, a
derived ``event_date`` partition column, and the default
``overwrite_partition`` write mode keyed on it so window re-extraction stays
idempotent.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "APPLICATIONS_SCHEMA",
    "APPLICATIONS_SPEC",
    "INTERVIEW_SCHEDULES_SCHEMA",
    "INTERVIEW_SCHEDULES_SPEC",
]

APPLICATIONS_SCHEMA = pa.schema(
    [
        pa.field("application_id", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("status", pa.string()),
        pa.field("candidate_id", pa.string()),
        pa.field("candidate_name", pa.string()),
        pa.field("candidate_email", pa.string()),
        pa.field("stage_id", pa.string()),
        pa.field("stage_title", pa.string()),
        pa.field("job_id", pa.string()),
        pa.field("job_title", pa.string()),
        pa.field("archived_at", pa.timestamp("us", tz="UTC")),
        pa.field("archive_reason", pa.string()),
        # Derived from updated_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

APPLICATIONS_SPEC = StreamSpec(
    name="applications",
    schema=APPLICATIONS_SCHEMA,
    primary_key=("application_id",),
    partition_by=("event_date",),
)

INTERVIEW_SCHEDULES_SCHEMA = pa.schema(
    [
        pa.field("schedule_id", pa.string()),
        pa.field("status", pa.string()),
        pa.field("application_id", pa.string()),
        pa.field("interview_stage_id", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        # The nested interviewEvents array, serialized with sorted keys and
        # fixed separators so reruns are byte-identical.
        pa.field("interview_events", pa.string()),
        # Derived from updated_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

INTERVIEW_SCHEDULES_SPEC = StreamSpec(
    name="interview_schedules",
    schema=INTERVIEW_SCHEDULES_SCHEMA,
    primary_key=("schedule_id",),
    partition_by=("event_date",),
)
