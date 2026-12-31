"""Fixed stream declarations for the Bitly connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

``clicks`` rows are day-granularity buckets: the API reports ``ts`` as the
bucket day, which the connector materializes as that day's UTC midnight —
the row timestamp the half-open window filter applies to. ``links`` rows are
windowed on ``created_at``.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "CLICKS_SCHEMA",
    "CLICKS_SPEC",
    "LINKS_SCHEMA",
    "LINKS_SPEC",
]

CLICKS_SCHEMA = pa.schema(
    [
        pa.field("day", pa.timestamp("us", tz="UTC")),
        pa.field("clicks", pa.int64()),
        # Derived from day (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

CLICKS_SPEC = StreamSpec(
    name="clicks",
    schema=CLICKS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

LINKS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("link", pa.string()),
        pa.field("long_url", pa.string()),
        pa.field("title", pa.string(), nullable=True),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("archived", pa.bool_()),
        pa.field("created_by", pa.string(), nullable=True),
        # Compact JSON array string of the link's tags; absent -> "[]".
        pa.field("tags", pa.string()),
        # Derived from created_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

LINKS_SPEC = StreamSpec(
    name="links",
    schema=LINKS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
