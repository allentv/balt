"""Fixed stream schemas for the Marketo connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Both streams mirror the documented Bulk Extract export columns (design.md
Decision 2); ``event_date`` is derived from the stream's window date field
(``activityDate`` for ``activities``, the configured date field for
``leads``) and is never requested from the API.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "ACTIVITIES_SCHEMA",
    "ACTIVITIES_SPEC",
    "ACTIVITY_FIELDS",
    "LEADS_SCHEMA",
    "LEADS_SPEC",
    "LEAD_FIELDS",
]

#: Export columns requested from the Bulk Activity Extract API — the declared
#: schema minus the derived ``event_date``. The activity export's default
#: column set is exactly this list, so the create request carries no
#: ``fields`` parameter (``columnHeaderNames`` stays unset too: headers are
#: the documented field API names).
ACTIVITY_FIELDS: tuple[str, ...] = (
    "marketoGUID",
    "leadId",
    "activityDate",
    "activityTypeId",
    "campaignId",
    "primaryAttributeValueId",
    "primaryAttributeValue",
    "attributes",
)

#: Export columns requested from the Bulk Lead Extract API (``fields`` is
#: required there) — the declared schema minus the derived ``event_date``.
LEAD_FIELDS: tuple[str, ...] = (
    "id",
    "email",
    "firstName",
    "lastName",
    "createdAt",
    "updatedAt",
)

ACTIVITIES_SCHEMA = pa.schema(
    [
        pa.field("marketoGUID", pa.string()),
        pa.field("leadId", pa.int64()),
        pa.field("activityDate", pa.timestamp("us", tz="UTC")),
        pa.field("activityTypeId", pa.int64()),
        pa.field("campaignId", pa.int64()),
        pa.field("primaryAttributeValueId", pa.int64()),
        pa.field("primaryAttributeValue", pa.string()),
        pa.field("attributes", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

ACTIVITIES_SPEC = StreamSpec(
    name="activities",
    schema=ACTIVITIES_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("marketoGUID",),
    partition_by=("event_date",),
)

LEADS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("email", pa.string()),
        pa.field("firstName", pa.string()),
        pa.field("lastName", pa.string()),
        pa.field("createdAt", pa.timestamp("us", tz="UTC")),
        pa.field("updatedAt", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

LEADS_SPEC = StreamSpec(
    name="leads",
    schema=LEADS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("id",),
    partition_by=("event_date",),
)
