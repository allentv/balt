"""Fixed stream declarations for the Employment Hero connector.

Schemas are declared here, never introspected from the API: every field is
explicit, every timestamp uses ``tz="UTC"``, and each stream derives
``event_date`` (the UTC date of its window time field) so writers can
partition on it and ``overwrite_partition`` reruns stay idempotent.

Declared columns are the near-universal scalars from the documented
response tables of ``GET /v1/organisations/{id}/employees`` and
``GET /v1/organisations/{id}/leave_requests``; every column is nullable
because a field absent from some records is SQL NULL.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["EMPLOYEES_SCHEMA", "EMPLOYEES_SPEC", "LEAVE_REQUESTS_SCHEMA", "LEAVE_REQUESTS_SPEC"]

#: Fixed projection of an Employment Hero employee object (scalar profile and
#: employment fields; nested objects such as ``teams``/``primary_manager`` are
#: deliberately not flattened). Windowed on the mutable ``updated_at`` — the
#: only time field the employee object exposes.
EMPLOYEES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("account_email", pa.string()),
        pa.field("first_name", pa.string()),
        pa.field("last_name", pa.string()),
        pa.field("middle_name", pa.string()),
        pa.field("known_as", pa.string()),
        pa.field("job_title", pa.string()),
        pa.field("country", pa.string()),
        pa.field("employing_entity", pa.string()),
        pa.field("code", pa.string()),
        pa.field("status", pa.string()),
        pa.field("employment_type", pa.string()),
        pa.field("start_date", pa.timestamp("us", tz="UTC")),
        pa.field("termination_date", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),  # derived from updated_at; never sent to the API
    ]
)

#: The ``employees`` stream: windowed on ``updated_at``, partitioned by the
#: derived ``event_date`` with the default ``overwrite_partition`` mode.
EMPLOYEES_SPEC = StreamSpec(
    name="employees",
    schema=EMPLOYEES_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

#: Fixed projection of an Employment Hero leave-request object. Windowed on the
#: immutable ``created_at`` (RFC 3339), so ascending pagination over a fixed
#: window is stable under concurrent tenant activity.
LEAVE_REQUESTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("employee_id", pa.string()),
        pa.field("employee_name", pa.string()),
        pa.field("leave_category_id", pa.string()),
        pa.field("leave_category_name", pa.string()),
        pa.field("status", pa.string()),
        pa.field("comment", pa.string()),
        pa.field("reason", pa.string()),
        pa.field("unit_type", pa.string()),
        pa.field("total_hours", pa.float64()),
        pa.field("total_units", pa.float64()),
        pa.field("processed", pa.bool_()),
        pa.field("start_date", pa.timestamp("us", tz="UTC")),
        pa.field("end_date", pa.timestamp("us", tz="UTC")),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("edited_at", pa.timestamp("us", tz="UTC")),
        pa.field("processed_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),  # derived from created_at; never sent to the API
    ]
)

#: The ``leave_requests`` stream: windowed on ``created_at``, partitioned by
#: the derived ``event_date`` with the default ``overwrite_partition`` mode.
LEAVE_REQUESTS_SPEC = StreamSpec(
    name="leave_requests",
    schema=LEAVE_REQUESTS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)
