"""Fixed stream declarations for the Iterable connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Column semantics:

- ``campaigns`` — the fixed campaign list stream; the source's camelCase
  fields map onto snake_case columns (``campaignState`` → ``campaign_state``),
  ``labels`` is carried as a compact JSON array string, and ``event_date`` is
  derived from ``created_at`` (the window column, epoch milliseconds parsed
  to tz-aware UTC).
- ``catalog_items`` — one stream per caller-bound catalog; the free-form
  item ``value`` object is carried as a compact JSON string (NULL when the
  API returns none) and ``event_date`` derives from ``last_modified``.
"""

import dataclasses

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "CAMPAIGNS_SCHEMA",
    "CAMPAIGNS_SPEC",
    "CATALOG_ITEMS_SCHEMA",
    "CATALOG_ITEMS_SPEC",
    "catalog_items_spec",
]

CAMPAIGNS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("name", pa.string()),
        pa.field("type", pa.string()),
        pa.field("campaign_state", pa.string()),
        pa.field("message_medium", pa.string()),
        pa.field("template_id", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("start_at", pa.timestamp("us", tz="UTC")),
        pa.field("ended_at", pa.timestamp("us", tz="UTC")),
        pa.field("send_size", pa.int64()),
        pa.field("labels", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

CAMPAIGNS_SPEC = StreamSpec(
    name="campaigns",
    schema=CAMPAIGNS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

CATALOG_ITEMS_SCHEMA = pa.schema(
    [
        pa.field("catalog_name", pa.string()),
        pa.field("item_id", pa.string()),
        pa.field("last_modified", pa.timestamp("us", tz="UTC")),
        pa.field("value", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

CATALOG_ITEMS_SPEC = StreamSpec(
    name="catalog_items",
    schema=CATALOG_ITEMS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)


def catalog_items_spec(name: str) -> StreamSpec:
    """The fixed ``catalog_items`` StreamSpec renamed for one bound catalog stream."""
    return dataclasses.replace(CATALOG_ITEMS_SPEC, name=name)
