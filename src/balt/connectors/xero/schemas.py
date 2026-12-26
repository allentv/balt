"""Fixed stream declarations for the Xero connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, ``date32`` document dates, a derived
``event_date`` partition column, and the default ``overwrite_partition`` write
mode keyed on it so window re-extraction stays idempotent (the AGENTS.md
schema-as-code rule). Every stream windows on ``UpdatedDateUTC``, Xero's
incremental-sync key, and carries its record id as the primary key for
deterministic ``(updated_date_utc, id)`` batch order.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "CONTACTS_SCHEMA",
    "CONTACTS_SPEC",
    "INVOICES_SCHEMA",
    "INVOICES_SPEC",
    "PAYMENTS_SCHEMA",
    "PAYMENTS_SPEC",
]

INVOICES_SCHEMA = pa.schema(
    [
        pa.field("invoice_id", pa.string()),
        pa.field("invoice_number", pa.string()),
        pa.field("type", pa.string()),
        pa.field("status", pa.string()),
        pa.field("invoice_date", pa.date32()),
        pa.field("due_date", pa.date32()),
        pa.field("currency_code", pa.string()),
        pa.field("subtotal", pa.float64()),
        pa.field("total", pa.float64()),
        pa.field("total_tax", pa.float64()),
        pa.field("amount_paid", pa.float64()),
        pa.field("amount_due", pa.float64()),
        pa.field("contact_id", pa.string()),
        pa.field("contact_name", pa.string()),
        pa.field("updated_date_utc", pa.timestamp("us", tz="UTC")),
        # Derived from updatedDateUTC (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

INVOICES_SPEC = StreamSpec(
    name="invoices",
    schema=INVOICES_SCHEMA,
    primary_key=("invoice_id",),
    partition_by=("event_date",),
)

CONTACTS_SCHEMA = pa.schema(
    [
        pa.field("contact_id", pa.string()),
        pa.field("contact_status", pa.string()),
        pa.field("name", pa.string()),
        pa.field("email_address", pa.string()),
        pa.field("is_supplier", pa.bool_()),
        pa.field("is_customer", pa.bool_()),
        pa.field("default_currency", pa.string()),
        pa.field("updated_date_utc", pa.timestamp("us", tz="UTC")),
        # Derived from updatedDateUTC (UTC date); contacts have no other date.
        pa.field("event_date", pa.date32()),
    ]
)

CONTACTS_SPEC = StreamSpec(
    name="contacts",
    schema=CONTACTS_SCHEMA,
    primary_key=("contact_id",),
    partition_by=("event_date",),
)

PAYMENTS_SCHEMA = pa.schema(
    [
        pa.field("payment_id", pa.string()),
        pa.field("payment_date", pa.date32()),
        pa.field("amount", pa.float64()),
        pa.field("reference", pa.string()),
        pa.field("status", pa.string()),
        pa.field("payment_type", pa.string()),
        pa.field("is_reconciled", pa.bool_()),
        pa.field("updated_date_utc", pa.timestamp("us", tz="UTC")),
        # Derived from updatedDateUTC (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

PAYMENTS_SPEC = StreamSpec(
    name="payments",
    schema=PAYMENTS_SCHEMA,
    primary_key=("payment_id",),
    partition_by=("event_date",),
)
