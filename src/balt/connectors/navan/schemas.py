"""Fixed stream declarations for the Navan connector.

Schemas are module-level and explicit — never introspected from the API —
with tz="UTC" on every timestamp field. ``transactions`` is day-grained and
keys its partition on the window field itself (``transaction_date``);
``audit_logs`` derives ``event_date`` (the UTC date of ``event_timestamp``)
so writers can partition on it (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["AUDIT_LOGS_SCHEMA", "AUDIT_LOGS_SPEC", "TRANSACTIONS_SCHEMA", "TRANSACTIONS_SPEC"]

#: Fixed projection of a Navan transaction: the shared default-field list of
#: the generic expense endpoint (identity, dates, amounts, approval, vendor,
#: reporting dimensions, ``modified_timestamp`` as informational). The
#: record's own ``_type`` names the concrete family (NavanCardTransaction,
#: manual, Connect, repayment, fee, …).
TRANSACTIONS_SCHEMA = pa.schema(
    [
        pa.field("_type", pa.string()),
        pa.field("id", pa.string()),
        pa.field("transaction_type", pa.string()),
        pa.field("activity_type", pa.string()),
        pa.field("transaction_date", pa.date32()),
        pa.field("posted_date", pa.date32()),
        pa.field("amount", pa.string()),
        pa.field("currency", pa.string()),
        pa.field("approval_status", pa.string()),
        pa.field("vendor_name", pa.string()),
        pa.field("employee_id", pa.string()),
        pa.field("department", pa.string()),
        pa.field("modified_timestamp", pa.timestamp("us", tz="UTC")),
    ]
)

#: The ``transactions`` stream: windowed on the day-grained immutable
#: ``transaction_date`` (a record's window instant is its UTC midnight) and
#: partitioned by that same column, so a day's records always land together
#: in exactly one partition.
TRANSACTIONS_SPEC = StreamSpec(
    name="transactions",
    schema=TRANSACTIONS_SCHEMA,
    primary_key=("id",),
    partition_by=("transaction_date",),
)

#: Fixed projection of a Navan audit log: the documented response fields
#: plus the allowlisted ``event_details`` object flattened into dotted
#: columns and the derived ``event_date`` partition column.
AUDIT_LOGS_SCHEMA = pa.schema(
    [
        pa.field("audit_log_uuid", pa.string()),
        pa.field("event_timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("actor_id", pa.string()),
        pa.field("actor_name", pa.string()),
        pa.field("company_id", pa.string()),
        pa.field("resource_id", pa.string()),
        pa.field("resource_category", pa.string()),
        pa.field("event_name", pa.string()),
        pa.field("resource_operation", pa.string()),
        pa.field("event_details.subject", pa.string()),
        pa.field("event_details.field", pa.string()),
        pa.field("event_details.description", pa.string()),
        pa.field("event_details.old_value", pa.string()),
        pa.field("event_details.new_value", pa.string()),
    ]
)

#: The ``audit_logs`` stream: windowed on the RFC-3339 ``event_timestamp``
#: with the derived UTC ``event_date`` partition column (the
#: buildkite/zuora precedent for timestamp-keyed streams).
AUDIT_LOGS_SPEC = StreamSpec(
    name="audit_logs",
    schema=AUDIT_LOGS_SCHEMA,
    primary_key=("audit_log_uuid",),
    partition_by=("event_date",),
)
