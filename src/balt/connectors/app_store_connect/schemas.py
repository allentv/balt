"""Fixed stream schemas for the App Store Connect connector.

Two module-level ``StreamSpec`` constants — one per requested report
configuration — declared explicitly and never introspected from the API
(the postgres/facebook_ads/google_play_console house pattern). ``report_date``
is the report day parsed from the TSV's ``Begin Date`` column (``MM/DD/YYYY``
into ``date32``), ``event_date`` is the derived event day and the
``partition_by`` column of the default ``overwrite_partition`` write mode, and
every remaining declared column keeps its Apple header label:

- ``sales`` (``SALES``/``SUMMARY``/``DAILY``/``1_0``): the revenue core of the
  Summary Sales Report plus the nullable ``CMB`` bundle-credit flag.
- ``subscriptions`` (``SUBSCRIPTION``/``SUMMARY``/``DAILY``/``1_3``): the same
  revenue core plus the subscription-only ``Subscription`` and ``Period``
  columns and the nullable ``Proceeds Reason``.

Columns Apple documents as always populated are declared ``nullable=False``
and an empty value in a row raises instead of NULL-filling; columns whose
field table explicitly allows blank values (``CMB``, ``Proceeds Reason``)
are ``nullable=True`` and sort before any non-NULL value. Undeclared report
columns — ``Begin Date``'s redundant ``End Date`` twin, ``Promo Code``,
``Parent Identifier``, ``Provider Country``, ... — are projected away and can
never widen the emitted schema. Metric columns typed ``DECIMAL(18,2)`` by
Apple (``Units``, ``Developer Proceeds``, ``Customer Price``) declare
``float64``.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["SALES_SCHEMA", "SALES_SPEC", "SUBSCRIPTIONS_SCHEMA", "SUBSCRIPTIONS_SPEC"]

#: Columns shared by both report configurations: the Summary Sales Report
#: revenue core (Apple header labels, documented types).
_REVENUE_COLUMNS: tuple[pa.Field, ...] = (
    pa.field("Provider", pa.string(), nullable=False),
    pa.field("SKU", pa.string(), nullable=False),
    pa.field("Title", pa.string(), nullable=False),
    pa.field("Product Type Identifier", pa.string(), nullable=False),
    # DECIMAL(18,2), signed: negative values are refunds/CMB credits.
    pa.field("Units", pa.float64(), nullable=False),
    pa.field("Developer Proceeds", pa.float64(), nullable=False),
    pa.field("Customer Price", pa.float64(), nullable=False),
    pa.field("Customer Currency", pa.string(), nullable=False),
    pa.field("Country Code", pa.string(), nullable=False),
    pa.field("Currency of Proceeds", pa.string(), nullable=False),
)

SALES_SCHEMA = pa.schema(
    [
        # Parsed from the report's ``Begin Date`` (MM/DD/YYYY).
        pa.field("report_date", pa.date32(), nullable=False),
        # Derived from report_date; partition column, never in the TSV.
        pa.field("event_date", pa.date32(), nullable=False),
        *_REVENUE_COLUMNS,
        # Field table: "Otherwise this field is blank."
        pa.field("CMB", pa.string()),
    ]
)

SALES_SPEC = StreamSpec(
    name="sales",
    schema=SALES_SCHEMA,
    partition_by=("event_date",),
)

SUBSCRIPTIONS_SCHEMA = pa.schema(
    [
        pa.field("report_date", pa.date32(), nullable=False),
        pa.field("event_date", pa.date32(), nullable=False),
        *_REVENUE_COLUMNS,
        pa.field("Subscription", pa.string(), nullable=False),
        pa.field("Period", pa.string(), nullable=False),
        # Field table: "Otherwise, you receive 70% and the field is blank."
        pa.field("Proceeds Reason", pa.string()),
    ]
)

SUBSCRIPTIONS_SPEC = StreamSpec(
    name="subscriptions",
    schema=SUBSCRIPTIONS_SCHEMA,
    partition_by=("event_date",),
)
