"""Fixed stream declarations for the ServiceNow connector.

Schemas are module-level and explicit — never introspected from the instance —
with ``tz="UTC"`` on every timestamp field, reference columns as strings, and
a derived ``event_date`` partition column (the UTC date of ``sys_created_on``)
so the default ``overwrite_partition`` write mode stays idempotent per window
(the AGENTS.md schema-as-code rule).

Column sets are taken from the official ServiceNow documentation examples:
the Table API's incident example, the Change Management API examples, and the
SCIM API field mapping for ``sys_user`` (see the change's design.md).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "CHANGE_REQUEST_SCHEMA",
    "CHANGE_REQUEST_SPEC",
    "INCIDENT_SCHEMA",
    "INCIDENT_SPEC",
    "SYS_USER_SCHEMA",
    "SYS_USER_SPEC",
]

#: ITSM incident records from ``GET /api/now/table/incident``: verified columns
#: from the Table API's official incident example, windowed on the immutable
#: ``sys_created_on``.
INCIDENT_SCHEMA = pa.schema(
    [
        pa.field("sys_id", pa.string()),
        pa.field("number", pa.string()),
        pa.field("state", pa.string()),
        pa.field("priority", pa.string()),
        pa.field("impact", pa.string()),
        pa.field("urgency", pa.string()),
        pa.field("severity", pa.string()),
        pa.field("category", pa.string()),
        pa.field("subcategory", pa.string()),
        pa.field("short_description", pa.string()),
        pa.field("description", pa.string()),
        pa.field("active", pa.string()),
        pa.field("close_code", pa.string()),
        pa.field("caller_id", pa.string()),
        pa.field("assignment_group", pa.string()),
        pa.field("assigned_to", pa.string()),
        pa.field("opened_by", pa.string()),
        pa.field("opened_at", pa.timestamp("us", tz="UTC")),
        pa.field("resolved_at", pa.timestamp("us", tz="UTC")),
        pa.field("closed_at", pa.timestamp("us", tz="UTC")),
        pa.field("sys_created_on", pa.timestamp("us", tz="UTC")),
        pa.field("sys_updated_on", pa.timestamp("us", tz="UTC")),
        # Derived from sys_created_on (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

INCIDENT_SPEC = StreamSpec(
    name="incident",
    schema=INCIDENT_SCHEMA,
    partition_by=("event_date",),
)

#: Change-request records from ``GET /api/now/table/change_request``: verified
#: columns from the Change Management API examples, same window field.
CHANGE_REQUEST_SCHEMA = pa.schema(
    [
        pa.field("sys_id", pa.string()),
        pa.field("number", pa.string()),
        pa.field("state", pa.string()),
        pa.field("type", pa.string()),
        pa.field("risk", pa.string()),
        pa.field("category", pa.string()),
        pa.field("approval", pa.string()),
        pa.field("short_description", pa.string()),
        pa.field("description", pa.string()),
        pa.field("justification", pa.string()),
        pa.field("close_code", pa.string()),
        pa.field("assignment_group", pa.string()),
        pa.field("assigned_to", pa.string()),
        pa.field("requested_by", pa.string()),
        pa.field("closed_at", pa.timestamp("us", tz="UTC")),
        pa.field("sys_created_on", pa.timestamp("us", tz="UTC")),
        pa.field("sys_updated_on", pa.timestamp("us", tz="UTC")),
        # Derived from sys_created_on (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

CHANGE_REQUEST_SPEC = StreamSpec(
    name="change_request",
    schema=CHANGE_REQUEST_SCHEMA,
    partition_by=("event_date",),
)

#: Platform user dimension from ``GET /api/now/table/sys_user``: columns
#: verified through the official SCIM field mapping (``userName`` ->
#: ``user_name``, ``displayName`` -> ``name``, ``emails.value`` -> ``email``,
#: ``meta.created`` -> ``sys_created_on``, ``meta.lastModified`` ->
#: ``sys_updated_on``); the join anchor for ``caller_id``/``assigned_to``/
#: ``requested_by`` sys_ids.
SYS_USER_SCHEMA = pa.schema(
    [
        pa.field("sys_id", pa.string()),
        pa.field("user_name", pa.string()),
        pa.field("name", pa.string()),
        pa.field("email", pa.string()),
        pa.field("active", pa.string()),
        pa.field("title", pa.string()),
        pa.field("department", pa.string()),
        pa.field("manager", pa.string()),
        pa.field("sys_created_on", pa.timestamp("us", tz="UTC")),
        pa.field("sys_updated_on", pa.timestamp("us", tz="UTC")),
        # Derived from sys_created_on (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

SYS_USER_SPEC = StreamSpec(
    name="sys_user",
    schema=SYS_USER_SCHEMA,
    partition_by=("event_date",),
)
