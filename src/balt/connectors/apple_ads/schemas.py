"""Fixed schemas for the Apple Ads report streams.

Schemas are module-level and explicit — never introspected from the API
(AGENTS.md schema-as-code): both streams key on ``event_date`` (a plain
calendar day, so no timestamp field exists and ``tz="UTC"`` never applies)
and load with the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent. ``local_spend`` is declared
``float64`` even though the report returns ``localSpend.amount`` as a JSON
string; ``currency`` sits beside it as declared.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["AD_GROUPS_SCHEMA", "AD_GROUPS_SPEC", "CAMPAIGNS_SCHEMA", "CAMPAIGNS_SPEC"]

CAMPAIGNS_SCHEMA = pa.schema(
    [
        pa.field("campaign_id", pa.string()),
        pa.field("campaign_name", pa.string()),
        pa.field("event_date", pa.date32()),
        pa.field("impressions", pa.int64()),
        pa.field("taps", pa.int64()),
        pa.field("local_spend", pa.float64()),
        pa.field("currency", pa.string()),
    ]
)

CAMPAIGNS_SPEC = StreamSpec(
    name="campaigns",
    schema=CAMPAIGNS_SCHEMA,
    partition_by=("event_date",),
)

AD_GROUPS_SCHEMA = pa.schema(
    [
        pa.field("ad_group_id", pa.string()),
        pa.field("ad_group_name", pa.string()),
        pa.field("campaign_id", pa.string()),
        pa.field("event_date", pa.date32()),
        pa.field("impressions", pa.int64()),
        pa.field("taps", pa.int64()),
        pa.field("local_spend", pa.float64()),
        pa.field("currency", pa.string()),
    ]
)

AD_GROUPS_SPEC = StreamSpec(
    name="ad_groups",
    schema=AD_GROUPS_SCHEMA,
    partition_by=("event_date",),
)
