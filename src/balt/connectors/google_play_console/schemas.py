"""Fixed stream schemas for the Google Play Console connector.

One module-level ``StreamSpec`` per cataloged metric set — declared explicitly
and never introspected from the API (the postgres/fireworks house pattern).
``bucket_start`` is the hourly bucket start as ``timestamp[us, tz="UTC"]``,
``event_date`` is its UTC calendar date and the ``partition_by`` column of the
default ``overwrite_partition`` write mode, dimension columns follow Google's
declared dimension types (``versionCode`` is ``int64``, the rest are strings),
and metric columns are ``float64`` parses of ``google.type.Decimal`` values.

Only metrics Google documents as supported in HOURLY granularity are
declared: the rolling 28-day weighted rates, ``userPerceivedCrashRate7dUserWeighted``,
and the ANR 7-day weighted rates are documented as "Not supported in HOURLY
granularity" and therefore excluded. ``crashRate7dUserWeighted`` carries no
such note on the query reference and is declared for ``crash_rate``.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "ANR_RATE_SCHEMA",
    "ANR_RATE_SPEC",
    "CRASH_RATE_SCHEMA",
    "CRASH_RATE_SPEC",
    "DIMENSIONS",
    "METRIC_SETS",
]

#: Dimension columns requested from the API, in declared schema order. All
#: cataloged metric sets support this same breakdown (vitals.crashrate and
#: vitals.anrrate declare identical dimension lists).
DIMENSIONS: tuple[str, ...] = (
    "apiLevel",  # string per the API's dimension typing
    "versionCode",  # int64 -> ``int64Value`` in the response
    "deviceModel",
    "deviceBrand",
    "deviceType",
    "countryCode",
)

CRASH_RATE_SCHEMA = pa.schema(
    [
        pa.field("bucket_start", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("apiLevel", pa.string()),
        pa.field("versionCode", pa.int64()),
        pa.field("deviceModel", pa.string()),
        pa.field("deviceBrand", pa.string()),
        pa.field("deviceType", pa.string()),
        pa.field("countryCode", pa.string()),
        pa.field("crashRate", pa.float64()),
        pa.field("crashRate7dUserWeighted", pa.float64()),
        pa.field("userPerceivedCrashRate", pa.float64()),
        pa.field("distinctUsers", pa.float64()),
    ]
)

CRASH_RATE_SPEC = StreamSpec(
    name="crash_rate",
    schema=CRASH_RATE_SCHEMA,
    partition_by=("event_date",),
)

ANR_RATE_SCHEMA = pa.schema(
    [
        pa.field("bucket_start", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("apiLevel", pa.string()),
        pa.field("versionCode", pa.int64()),
        pa.field("deviceModel", pa.string()),
        pa.field("deviceBrand", pa.string()),
        pa.field("deviceType", pa.string()),
        pa.field("countryCode", pa.string()),
        pa.field("anrRate", pa.float64()),
        pa.field("userPerceivedAnrRate", pa.float64()),
        pa.field("distinctUsers", pa.float64()),
    ]
)

ANR_RATE_SPEC = StreamSpec(
    name="anr_rate",
    schema=ANR_RATE_SCHEMA,
    partition_by=("event_date",),
)

#: Metric-set catalog: metric-set id -> its declared stream spec. A binding
#: names an id from this catalog; an unknown id raises listing these keys.
METRIC_SETS: dict[str, StreamSpec] = {
    "crashRateMetricSet": CRASH_RATE_SPEC,
    "anrRateMetricSet": ANR_RATE_SPEC,
}
