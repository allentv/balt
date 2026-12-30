"""Fixed stream declarations for the Shopify connector.

Schemas are declared here, never introspected from the API: every field is
explicit, every timestamp uses ``tz="UTC"``, money values stay strings (never
floats), list columns are ``pa.list_(pa.string())``, and each stream derives
``event_date`` from its ``updated_at`` window column so the default
``overwrite_partition`` write mode keyed on it keeps reruns idempotent.

All columns are nullable (the drift rule: JSON-absent ≡ SQL NULL; a null
``updated_at`` excludes the record upstream in ``connector.py``).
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

_TIMESTAMP = pa.timestamp("us", tz="UTC")

#: Fixed projection of a Shopify order: scalar order fields, the money total as
#: a string (no float conversion of money), the flattened customer id, and the
#: derived ``event_date`` partition column.
ORDERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("number", pa.int64()),
        pa.field("email", pa.string()),
        pa.field("customer_id", pa.string()),
        pa.field("created_at", _TIMESTAMP),
        pa.field("updated_at", _TIMESTAMP),
        pa.field("processed_at", _TIMESTAMP),
        pa.field("cancelled_at", _TIMESTAMP),
        pa.field("closed_at", _TIMESTAMP),
        pa.field("currency_code", pa.string()),
        pa.field("financial_status", pa.string()),
        pa.field("fulfillment_status", pa.string()),
        pa.field("test", pa.bool_()),
        pa.field("tags", pa.list_(pa.string())),
        pa.field("total_price", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: Fixed projection of a Shopify product (catalog edits refresh via
#: ``updated_at``; ``published_at`` is nullable for unpublished drafts).
PRODUCTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("title", pa.string()),
        pa.field("handle", pa.string()),
        pa.field("status", pa.string()),
        pa.field("vendor", pa.string()),
        pa.field("product_type", pa.string()),
        pa.field("tags", pa.list_(pa.string())),
        pa.field("published_at", _TIMESTAMP),
        pa.field("created_at", _TIMESTAMP),
        pa.field("updated_at", _TIMESTAMP),
        pa.field("event_date", pa.date32()),
    ]
)

#: Fixed projection of a Shopify customer. ``email`` comes from
#: ``defaultEmailAddress.emailAddress`` (the flat ``email`` field is
#: deprecated); name/email/phone are protected customer data and stay NULL
#: until the app is approved for that access.
CUSTOMERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("first_name", pa.string()),
        pa.field("last_name", pa.string()),
        pa.field("phone", pa.string()),
        pa.field("email", pa.string()),
        pa.field("number_of_orders", pa.string()),
        pa.field("amount_spent", pa.string()),
        pa.field("state", pa.string()),
        pa.field("tags", pa.list_(pa.string())),
        pa.field("created_at", _TIMESTAMP),
        pa.field("updated_at", _TIMESTAMP),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``orders`` stream: windowed on ``updated_at``, partitioned by the
#: derived ``event_date`` with the default ``overwrite_partition`` mode.
ORDERS_SPEC = StreamSpec(
    name="orders",
    schema=ORDERS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: The ``products`` stream: windowed on ``updated_at`` (catalog edits).
PRODUCTS_SPEC = StreamSpec(
    name="products",
    schema=PRODUCTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: The ``customers`` stream: windowed on ``updated_at`` (profile edits; a new
#: customer's ``updated_at`` equals its creation instant).
CUSTOMERS_SPEC = StreamSpec(
    name="customers",
    schema=CUSTOMERS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
