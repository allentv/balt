"""Fixed stream schemas for the X Ads analytics connector.

Every schema is declared explicitly (never introspected from the API):
timestamps are ``timestamp[us, tz="UTC"]``, ``event_date`` is the UTC calendar
date derived from each hourly bucket start and is the partition column of
every spec, and all specs keep the default ``overwrite_partition`` write mode.
Metric columns are nullable ``int64``: a null value is the API's "entity did
not serve" signal and is emitted as NULL rather than a fabricated zero, and
``billed_charge_local_micro`` stays in micros to avoid float money.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "CAMPAIGNS_SCHEMA",
    "CAMPAIGNS_SPEC",
    "PROMOTED_TWEETS_SCHEMA",
    "PROMOTED_TWEETS_SPEC",
]

# Declared metrics, requested through metric_groups=ENGAGEMENT,BILLING.
_METRIC_FIELDS = (
    pa.field("impressions", pa.int64()),
    pa.field("clicks", pa.int64()),
    pa.field("engagements", pa.int64()),
    pa.field("billed_charge_local_micro", pa.int64()),
)

CAMPAIGNS_SCHEMA = pa.schema(
    [
        pa.field("entity_id", pa.string()),
        pa.field("bucket_start", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        *_METRIC_FIELDS,
    ]
)

CAMPAIGNS_SPEC = StreamSpec(
    name="campaigns",
    schema=CAMPAIGNS_SCHEMA,
    partition_by=("event_date",),
)

PROMOTED_TWEETS_SCHEMA = pa.schema(
    [
        pa.field("entity_id", pa.string()),
        pa.field("bucket_start", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        *_METRIC_FIELDS,
    ]
)

PROMOTED_TWEETS_SPEC = StreamSpec(
    name="promoted_tweets",
    schema=PROMOTED_TWEETS_SCHEMA,
    partition_by=("event_date",),
)
