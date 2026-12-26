"""Fixed schemas for Zuora Billing streams.

Schemas are explicit and never introspected from the API: every timestamp is
tz-aware UTC, date fields are ``date32``, and ``event_date`` (the UTC date of
``updatedDate``) is derived at extraction time so ``overwrite_partition`` loads
stay idempotent per partition.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["INVOICES_SCHEMA", "INVOICES_SPEC"]

INVOICES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("invoiceNumber", pa.string()),
        pa.field("accountId", pa.string()),
        pa.field("status", pa.string()),
        pa.field("invoiceDate", pa.date32()),
        pa.field("dueDate", pa.date32()),
        pa.field("amount", pa.float64()),
        pa.field("updatedDate", pa.timestamp("us", tz="UTC")),
        # Derived from updatedDate (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

INVOICES_SPEC = StreamSpec(
    name="invoices",
    schema=INVOICES_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)
