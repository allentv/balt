"""Fixed stream declarations for the Deputy connector.

Schemas are module-level and explicit — never introspected from the install's
``INFO`` endpoint — with ``tz="UTC"`` on every timestamp field, Deputy's
documented data elements as columns (see developer.deputy.com/docs/employee,
/timesheet, and /leave), a derived ``event_date`` partition column (the UTC
date of ``Created``), and the default ``overwrite_partition`` write mode keyed
on it so window re-extraction stays idempotent.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "EMPLOYEES_SCHEMA",
    "EMPLOYEES_SPEC",
    "LEAVE_SCHEMA",
    "LEAVE_SPEC",
    "TIMESHEETS_SCHEMA",
    "TIMESHEETS_SPEC",
]

#: Fixed projection of a Deputy ``Employee`` record.
EMPLOYEES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("company", pa.int64()),
        pa.field("first_name", pa.string()),
        pa.field("last_name", pa.string()),
        pa.field("display_name", pa.string()),
        pa.field("active", pa.bool_()),
        pa.field("start_date", pa.date32()),
        pa.field("termination_date", pa.date32()),
        pa.field("role", pa.int64()),
        pa.field("user", pa.int64()),
        pa.field("creator", pa.int64()),
        pa.field("created", pa.timestamp("us", tz="UTC")),
        pa.field("modified", pa.timestamp("us", tz="UTC")),
        # Derived from created (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``employees`` stream: windowed on the immutable ``Created`` field,
#: partitioned by the derived ``event_date``.
EMPLOYEES_SPEC = StreamSpec(
    name="employees",
    schema=EMPLOYEES_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

#: Fixed projection of a Deputy ``Timesheet`` record. ``StartTime``/``EndTime``
#: are Deputy's Unix integers; ``Mealbreak`` passes through verbatim (Deputy
#: returns an install-local ISO-8601 value or null).
TIMESHEETS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("employee", pa.int64()),
        pa.field("date", pa.date32()),
        pa.field("start_time", pa.timestamp("us", tz="UTC")),
        pa.field("end_time", pa.timestamp("us", tz="UTC")),
        pa.field("mealbreak", pa.string()),
        pa.field("total_time", pa.float64()),
        pa.field("cost", pa.float64()),
        pa.field("roster", pa.int64()),
        pa.field("operational_unit", pa.int64()),
        pa.field("is_in_progress", pa.bool_()),
        pa.field("is_leave", pa.bool_()),
        pa.field("leave_id", pa.int64()),
        pa.field("time_approved", pa.bool_()),
        pa.field("pay_rule_approved", pa.bool_()),
        pa.field("discarded", pa.bool_()),
        pa.field("validation_flag", pa.int64()),
        pa.field("creator", pa.int64()),
        pa.field("created", pa.timestamp("us", tz="UTC")),
        pa.field("modified", pa.timestamp("us", tz="UTC")),
        # Derived from created (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``timesheets`` stream: windowed on the immutable ``Created`` field
#: (``Date``/``StartTime`` shift when a manager edits a shift), partitioned by
#: the derived ``event_date``.
TIMESHEETS_SPEC = StreamSpec(
    name="timesheets",
    schema=TIMESHEETS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

#: Fixed projection of a Deputy ``Leave`` (leave request) record.
LEAVE_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("employee", pa.int64()),
        pa.field("employee_history", pa.int64()),
        pa.field("company", pa.int64()),
        pa.field("leave_rule", pa.int64()),
        pa.field("date_start", pa.date32()),
        pa.field("date_end", pa.date32()),
        pa.field("days", pa.float64()),
        pa.field("approver_time", pa.int64()),
        pa.field("approver_pay", pa.int64()),
        pa.field("comment", pa.string()),
        pa.field("status", pa.int64()),
        pa.field("approval_comment", pa.string()),
        pa.field("total_hours", pa.float64()),
        pa.field("external_id", pa.int64()),
        pa.field("creator", pa.int64()),
        pa.field("created", pa.timestamp("us", tz="UTC")),
        pa.field("modified", pa.timestamp("us", tz="UTC")),
        # Derived from created (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``leave`` stream: windowed on ``Created`` (leave requests can be
#: amended, so ``DateStart`` is not a stable window key), partitioned by the
#: derived ``event_date``.
LEAVE_SPEC = StreamSpec(
    name="leave",
    schema=LEAVE_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)
