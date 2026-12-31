"""Fixed stream declarations for the Commercetools connector.

Schemas are module-level and explicit — never introspected from the project —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

All three streams are fully nullable: a declared column absent from only some
records of a page emits NULL for those rows (sparse JSON ≡ unset ≡ SQL NULL).
Only API-guaranteed (Required) fields are declared — commercetools omits unset
fields, so an optional column would make the page-level drift check fire on a
page where legitimately no record carries it.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "CUSTOMERS_SCHEMA",
    "CUSTOMERS_SPEC",
    "ORDERS_SCHEMA",
    "ORDERS_SPEC",
    "PRODUCTS_SCHEMA",
    "PRODUCTS_SPEC",
]

#: Fixed projection of a commercetools Product (required type fields) plus the
#: derived ``event_date`` partition column.
PRODUCTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("version", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("last_modified_at", pa.timestamp("us", tz="UTC")),
        pa.field("product_type_id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("slug", pa.string()),
        pa.field("published", pa.bool_()),
        pa.field("has_staged_changes", pa.bool_()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``products`` stream: windowed on the immutable ``created_at``,
#: partitioned by the derived ``event_date`` with the default
#: ``overwrite_partition`` mode.
PRODUCTS_SPEC = StreamSpec(
    name="products",
    schema=PRODUCTS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

#: Fixed projection of a commercetools Order (required type fields) plus the
#: derived ``event_date`` partition column.
ORDERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("version", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("last_modified_at", pa.timestamp("us", tz="UTC")),
        pa.field("order_state", pa.string()),
        pa.field("total_price_cent_amount", pa.int64()),
        pa.field("total_price_currency", pa.string()),
        pa.field("line_item_count", pa.int64()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``orders`` stream: windowed on the immutable ``created_at``,
#: partitioned by the derived ``event_date`` with the default
#: ``overwrite_partition`` mode.
ORDERS_SPEC = StreamSpec(
    name="orders",
    schema=ORDERS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

#: Fixed projection of a commercetools Customer (required type fields) plus
#: the derived ``event_date`` partition column.
CUSTOMERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("version", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("last_modified_at", pa.timestamp("us", tz="UTC")),
        pa.field("email", pa.string()),
        pa.field("is_email_verified", pa.bool_()),
        pa.field("address_count", pa.int64()),
        pa.field("authentication_mode", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``customers`` stream: windowed on the immutable ``created_at``,
#: partitioned by the derived ``event_date`` with the default
#: ``overwrite_partition`` mode.
CUSTOMERS_SPEC = StreamSpec(
    name="customers",
    schema=CUSTOMERS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)
