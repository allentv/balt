"""Fixed stream declarations for the YouTube Analytics connector.

Schemas are module-level and explicit — never introspected from the API —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

``day`` is the Analytics API's Pacific-time day label materialized as that
label's UTC midnight — the row timestamp the half-open window filter applies
to (see ``README.md`` for the Pacific-day caveat).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["DAILY_SCHEMA", "DAILY_SPEC", "VIDEO_DAILY_SCHEMA", "VIDEO_DAILY_SPEC"]

#: The metric columns shared by both streams (API names differ in casing only).
_METRIC_FIELDS = (
    pa.field("views", pa.int64()),
    pa.field("likes", pa.int64()),
    pa.field("estimated_minutes_watched", pa.float64()),
    pa.field("subscribers_gained", pa.int64()),
    pa.field("subscribers_lost", pa.int64()),
)

DAILY_SCHEMA = pa.schema(
    [
        pa.field("day", pa.timestamp("us", tz="UTC")),
        *_METRIC_FIELDS,
        # Derived from day (UTC date of the reported label); never requested.
        pa.field("event_date", pa.date32()),
    ]
)

DAILY_SPEC = StreamSpec(
    name="daily",
    schema=DAILY_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

VIDEO_DAILY_SCHEMA = pa.schema(
    [
        pa.field("day", pa.timestamp("us", tz="UTC")),
        # Nullable: deleted/private videos can report as empty labels.
        pa.field("video", pa.string(), nullable=True),
        *_METRIC_FIELDS,
        # Derived from day (UTC date of the reported label); never requested.
        pa.field("event_date", pa.date32()),
    ]
)

VIDEO_DAILY_SPEC = StreamSpec(
    name="video_daily",
    schema=VIDEO_DAILY_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
