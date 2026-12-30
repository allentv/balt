"""Fixed stream declarations for the Instagram connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

``account_insights`` is long-format: one row per (``metric``, ``period_end``)
so a metric with no data for the range contributes no row instead of a
NULL-filled one. ``media`` mirrors the Graph API media edge's declared
``fields`` exactly; ``caption`` and ``permalink`` are nullable because the
source may omit them (hidden captions, videos with copyrighted audio).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "ACCOUNT_INSIGHTS_SCHEMA",
    "ACCOUNT_INSIGHTS_SPEC",
    "MEDIA_SCHEMA",
    "MEDIA_SPEC",
]

ACCOUNT_INSIGHTS_SCHEMA = pa.schema(
    [
        pa.field("metric", pa.string()),
        pa.field("value", pa.int64()),
        pa.field("period_end", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

ACCOUNT_INSIGHTS_SPEC = StreamSpec(
    name="account_insights",
    schema=ACCOUNT_INSIGHTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

MEDIA_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("caption", pa.string()),
        pa.field("media_type", pa.string()),
        pa.field("permalink", pa.string()),
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

MEDIA_SPEC = StreamSpec(
    name="media",
    schema=MEDIA_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
