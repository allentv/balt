"""Fixed stream schemas for the AppsFlyer connector.

One module-level ``pa.Schema``/``StreamSpec`` pair per Pull API report —
declared explicitly and never introspected from the CSV responses (the
postgres/facebook_ads house pattern).

``aggregates`` mirrors the ``partners_by_date_report`` field reference:
``date`` is the attribution date (``yyyy-mm-dd`` → ``date32``), the metric
columns are the report's counts and ``Total revenue``, and ``event_date`` is
derived from ``date`` at extraction time so ``overwrite_partition`` loads
stay idempotent per partition. Only ``campaign`` is nullable — an empty cell
in any other declared column is a hard error.

``installs`` mirrors the raw-data ``installs_report`` default field list:
``install_time`` is ``yyyy-mm-dd hh:mm:ss`` UTC → ``timestamp[us, tz="UTC"]``
and ``event_date`` is its UTC calendar date. Nullable fields are exactly the
ones AppsFlyer leaves blank on some rows (``attributed_touch_time``, ``ad``,
``idfa``, ``customer_user_id``); the remaining ~70 default report fields
(contributor columns, identifiers, cost, geo detail) are dropped at parse
time unless later declared.

Every timestamp field is tz-aware UTC — ``StreamSpec`` rejects anything else
at construction.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "AGGREGATES_SCHEMA",
    "AGGREGATES_SPEC",
    "INSTALLS_SCHEMA",
    "INSTALLS_SPEC",
]

AGGREGATES_SCHEMA = pa.schema(
    [
        pa.field("date", pa.date32(), nullable=False),
        pa.field("media_source", pa.string(), nullable=False),
        pa.field("campaign", pa.string()),
        pa.field("clicks", pa.int64(), nullable=False),
        pa.field("installs", pa.int64(), nullable=False),
        pa.field("sessions", pa.int64(), nullable=False),
        pa.field("loyal_users", pa.int64(), nullable=False),
        pa.field("revenue", pa.float64(), nullable=False),
        # Derived from date (the attribution date); never read from the CSV.
        pa.field("event_date", pa.date32(), nullable=False),
    ]
)

AGGREGATES_SPEC = StreamSpec(
    name="aggregates",
    schema=AGGREGATES_SCHEMA,
    partition_by=("event_date",),
)

INSTALLS_SCHEMA = pa.schema(
    [
        pa.field("install_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("attributed_touch_type", pa.string(), nullable=False),
        pa.field("attributed_touch_time", pa.timestamp("us", tz="UTC")),
        pa.field("media_source", pa.string(), nullable=False),
        pa.field("campaign", pa.string(), nullable=False),
        pa.field("adset", pa.string(), nullable=False),
        pa.field("ad", pa.string()),
        pa.field("country_code", pa.string(), nullable=False),
        pa.field("region", pa.string(), nullable=False),
        pa.field("platform", pa.string(), nullable=False),
        pa.field("device_type", pa.string(), nullable=False),
        pa.field("os_version", pa.string(), nullable=False),
        pa.field("app_version", pa.string(), nullable=False),
        pa.field("appsflyer_id", pa.string(), nullable=False),
        pa.field("advertising_id", pa.string(), nullable=False),
        pa.field("idfa", pa.string()),
        pa.field("customer_user_id", pa.string()),
        pa.field("is_retargeting", pa.bool_(), nullable=False),
        pa.field("is_primary_attribution", pa.bool_(), nullable=False),
        # Derived from install_time (its UTC calendar date).
        pa.field("event_date", pa.date32(), nullable=False),
    ]
)

INSTALLS_SPEC = StreamSpec(
    name="installs",
    schema=INSTALLS_SCHEMA,
    partition_by=("event_date",),
)
