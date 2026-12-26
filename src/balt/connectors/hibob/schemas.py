"""Fixed schemas for HiBob time-off streams.

Schemas are explicit and never introspected from the API: every timestamp is
tz-aware UTC, date fields are ``date32``, and ``event_date`` (the UTC date of
``created_on``) is derived at extraction time so ``overwrite_partition`` loads
stay idempotent per partition.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["TIME_OFF_CHANGES_SCHEMA", "TIME_OFF_CHANGES_SPEC"]

TIME_OFF_CHANGES_SCHEMA = pa.schema(
    [
        pa.field("change_type", pa.string()),
        pa.field("request_id", pa.int64()),
        pa.field("change_reason", pa.string()),
        pa.field("employee_id", pa.string()),
        pa.field("employee_name", pa.string()),
        pa.field("employee_email", pa.string()),
        pa.field("policy_type", pa.string()),
        pa.field("request_type", pa.string()),
        pa.field("duration_unit", pa.string()),
        pa.field("total_duration", pa.float64()),
        pa.field("total_cost", pa.float64()),
        pa.field("start_date", pa.date32()),
        pa.field("end_date", pa.date32()),
        pa.field("time_zone", pa.string()),
        pa.field("visibility", pa.string()),
        pa.field("created_on", pa.timestamp("us", tz="UTC")),
        pa.field("original_request_id", pa.int64()),
        pa.field("previous_request_id", pa.int64()),
        # Derived from created_on (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

TIME_OFF_CHANGES_SPEC = StreamSpec(
    name="time_off_changes",
    schema=TIME_OFF_CHANGES_SCHEMA,
    partition_by=("event_date",),
)
