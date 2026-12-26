"""Fixed stream schemas for the RevenueCat connector.

One module-level ``StreamSpec`` per stream — declared explicitly and never
introspected from the API (the postgres/gong house pattern). Both schemas
derive their ``event_date`` partition column from the stream's window
timestamp (``first_seen_at`` / ``purchased_at``) and default to
``write_mode="overwrite_partition"`` keyed on that column.

Epoch-millisecond API timestamps become ``timestamp("us", tz="UTC")``
(``StreamSpec`` rejects any other timezone at construction). Columns marked
non-null below mirror the design: RevenueCat always returns them, and the
connector raises rather than NULL-filling them. ``last_seen_*`` may be null
for customers the SDK has never reported a session for; ``country`` and
``revenue_commission`` may be null per the purchase resource documentation.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "SUBSCRIBERS_SCHEMA",
    "SUBSCRIBERS_SPEC",
    "TRANSACTIONS_SCHEMA",
    "TRANSACTIONS_SPEC",
]

#: Customer records from ``GET /v2/projects/{project_id}/customers``,
#: windowed on ``first_seen_at``. Nested ``active_entitlements`` /
#: ``attributes`` / ``experiment`` objects and ``object``/``project_id``
#: markers are deliberately not declared and are dropped at parse time.
SUBSCRIBERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("first_seen_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("last_seen_at", pa.timestamp("us", tz="UTC")),
        pa.field("last_seen_app_version", pa.string()),
        pa.field("last_seen_country", pa.string()),
        pa.field("last_seen_platform", pa.string()),
        pa.field("last_seen_platform_version", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

SUBSCRIBERS_SPEC = StreamSpec(
    name="subscribers",
    schema=SUBSCRIBERS_SCHEMA,
    partition_by=("event_date",),
)

#: Purchase records from
#: ``GET /v2/projects/{project_id}/customers/{customer_id}/purchases``,
#: windowed on ``purchased_at``. The nested ``revenue_in_usd`` object is
#: flattened to the declared ``revenue_*`` columns; nested ``entitlements``
#: and ``redemption`` objects and any other undeclared field are dropped.
TRANSACTIONS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("customer_id", pa.string(), nullable=False),
        pa.field("original_customer_id", pa.string(), nullable=False),
        pa.field("product_id", pa.string(), nullable=False),
        pa.field("purchased_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("quantity", pa.int64()),
        pa.field("status", pa.string()),
        pa.field("store", pa.string()),
        pa.field("environment", pa.string()),
        pa.field("store_purchase_identifier", pa.string()),
        pa.field("ownership", pa.string()),
        pa.field("country", pa.string()),
        pa.field("revenue_currency", pa.string()),
        pa.field("revenue_gross", pa.float64()),
        pa.field("revenue_commission", pa.float64()),
        pa.field("revenue_tax", pa.float64()),
        pa.field("revenue_proceeds", pa.float64()),
        pa.field("event_date", pa.date32()),
    ]
)

TRANSACTIONS_SPEC = StreamSpec(
    name="transactions",
    schema=TRANSACTIONS_SCHEMA,
    partition_by=("event_date",),
)
