"""Fixed stream declarations for the Square connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Only fields the Square reference marks as present on every object of the
stream are declared (ids, timestamps, ``status``/``state``, money flattened
to ``amount``/``currency``); deliberately optional fields such as ``note``,
``card_details``, ``closed_at``, or names on business-only customers are
excluded so a homogeneous page cannot trip the declared-column presence
check.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "CATALOG_SCHEMA",
    "CATALOG_SPEC",
    "CUSTOMERS_SCHEMA",
    "CUSTOMERS_SPEC",
    "ORDERS_SCHEMA",
    "ORDERS_SPEC",
    "PAYMENTS_SCHEMA",
    "PAYMENTS_SPEC",
]

#: Fixed projection of a Square payment (``GET /v2/payments``): the fields
#: present on every payment, with ``amount_money`` flattened to ``amount`` /
#: ``currency``, plus the derived ``event_date`` partition column.
PAYMENTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("app_id", pa.string()),
        pa.field("location_id", pa.string()),
        pa.field("status", pa.string()),
        pa.field("amount", pa.int64()),
        pa.field("currency", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``payments`` stream: windowed on the immutable ``created_at``,
#: partitioned by the derived ``event_date`` with ``overwrite_partition``.
PAYMENTS_SPEC = StreamSpec(
    name="payments",
    schema=PAYMENTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: Fixed projection of a Square order (``POST /v2/orders/search``); orders
#: carry ``state`` rather than ``status``.
ORDERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("location_id", pa.string()),
        pa.field("state", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``orders`` stream: windowed on the immutable ``created_at``.
ORDERS_SPEC = StreamSpec(
    name="orders",
    schema=ORDERS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: Fixed projection of a Square customer profile (``POST
#: /v2/customers/search``): ids and timestamps only — names, email, and
#: phone are deliberately optional on business-only customers.
CUSTOMERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``customers`` stream: windowed on the immutable ``created_at``.
CUSTOMERS_SPEC = StreamSpec(
    name="customers",
    schema=CUSTOMERS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: Fixed projection of a Square catalog object (``POST /v2/catalog/search``):
#: identity, type, and timestamps — type-specific payloads (``item_data``,
#: ``category_data``, ...) are excluded because they vary by ``type``.
CATALOG_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("type", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``catalog`` stream: windowed on the immutable ``created_at``.
CATALOG_SPEC = StreamSpec(
    name="catalog",
    schema=CATALOG_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
