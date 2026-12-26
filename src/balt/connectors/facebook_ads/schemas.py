"""Fixed schemas for Facebook Ads insight streams.

Schemas are explicit and never introspected from the API: every timestamp is
tz-aware UTC, metric columns declare numeric types even though the Graph API
returns JSON strings, and ``event_date`` (the UTC date of ``date_start``) is
derived at extraction time so ``overwrite_partition`` loads stay idempotent
per partition.

``date_start`` is reported as a day in the ad account's time zone; the
connector materializes it as that date's UTC midnight — the row timestamp the
half-open window filter applies to.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["ADS_SCHEMA", "ADS_SPEC", "CAMPAIGNS_SCHEMA", "CAMPAIGNS_SPEC"]

CAMPAIGNS_SCHEMA = pa.schema(
    [
        pa.field("campaign_id", pa.string()),
        pa.field("campaign_name", pa.string()),
        pa.field("date_start", pa.timestamp("us", tz="UTC")),
        pa.field("impressions", pa.int64()),
        pa.field("clicks", pa.int64()),
        pa.field("spend", pa.float64()),
        # Derived from date_start (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

CAMPAIGNS_SPEC = StreamSpec(
    name="campaigns",
    schema=CAMPAIGNS_SCHEMA,
    partition_by=("event_date",),
)

ADS_SCHEMA = pa.schema(
    [
        pa.field("ad_id", pa.string()),
        pa.field("ad_name", pa.string()),
        pa.field("campaign_id", pa.string()),
        pa.field("date_start", pa.timestamp("us", tz="UTC")),
        pa.field("impressions", pa.int64()),
        pa.field("clicks", pa.int64()),
        pa.field("spend", pa.float64()),
        # Derived from date_start (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

ADS_SPEC = StreamSpec(
    name="ads",
    schema=ADS_SCHEMA,
    partition_by=("event_date",),
)
