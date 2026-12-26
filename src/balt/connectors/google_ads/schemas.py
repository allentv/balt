"""Fixed schema for the Google Ads ``campaigns`` statistics stream.

The schema is declared once at module level and never introspected from the
API: every timestamp is tz-aware UTC, ``segments_date`` is the UTC midnight of
the reported ``segments.date`` (the row timestamp the window filter applies
to), and the derived ``event_date`` (the UTC date of ``segments_date``) is the
partition column so ``overwrite_partition`` loads keyed on the window's
partition column stay idempotent.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["CAMPAIGNS_SCHEMA", "CAMPAIGNS_SPEC"]

CAMPAIGNS_SCHEMA = pa.schema(
    [
        pa.field("campaign_id", pa.string()),
        pa.field("campaign_name", pa.string()),
        pa.field("campaign_status", pa.string()),
        pa.field("segments_date", pa.timestamp("us", tz="UTC")),
        pa.field("impressions", pa.int64()),
        pa.field("clicks", pa.int64()),
        pa.field("cost_micros", pa.int64()),
        # Derived from segments_date (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

CAMPAIGNS_SPEC = StreamSpec(
    name="campaigns",
    schema=CAMPAIGNS_SCHEMA,
    partition_by=("event_date",),
)
