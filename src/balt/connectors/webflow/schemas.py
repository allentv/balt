"""Fixed stream declarations for the Webflow connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

All three streams window on ``last_updated``: ``event_date`` is derived from
it at extraction time. The Webflow envelopes have stable vendor-documented
shapes regardless of a site's content model, so one fixed schema fits every
source; collection-specific CMS content beyond the promoted ``name``/``slug``
lives in the compact-JSON ``field_data`` column.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "COLLECTIONS_SCHEMA",
    "COLLECTIONS_SPEC",
    "ITEMS_SCHEMA",
    "ITEMS_SPEC",
    "SITES_SCHEMA",
    "SITES_SPEC",
]

SITES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("display_name", pa.string()),
        pa.field("short_name", pa.string()),
        pa.field("workspace_id", pa.string()),
        # Never-published sites report no time zone.
        pa.field("time_zone", pa.string()),
        pa.field("created_on", pa.timestamp("us", tz="UTC")),
        pa.field("last_updated", pa.timestamp("us", tz="UTC")),
        # Absent or null until the site is first published.
        pa.field("last_published", pa.timestamp("us", tz="UTC")),
        # Derived from last_updated (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

SITES_SPEC = StreamSpec(
    name="sites",
    schema=SITES_SCHEMA,
    partition_by=("event_date",),
)

COLLECTIONS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        # Stamped from the configured site id; the response does not carry it.
        pa.field("site_id", pa.string()),
        pa.field("display_name", pa.string()),
        pa.field("singular_name", pa.string()),
        pa.field("slug", pa.string()),
        pa.field("created_on", pa.timestamp("us", tz="UTC")),
        pa.field("last_updated", pa.timestamp("us", tz="UTC")),
        # Compact JSON of the collection's field definitions; absent -> "[]".
        pa.field("fields", pa.string()),
        # Derived from last_updated (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

COLLECTIONS_SPEC = StreamSpec(
    name="collections",
    schema=COLLECTIONS_SCHEMA,
    partition_by=("event_date",),
)

ITEMS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        # Stamped from the collection each item was read from.
        pa.field("collection_id", pa.string()),
        pa.field("cms_locale_id", pa.string()),
        # Promoted from fieldData, which requires both on every item.
        pa.field("name", pa.string()),
        pa.field("slug", pa.string()),
        pa.field("created_on", pa.timestamp("us", tz="UTC")),
        pa.field("last_updated", pa.timestamp("us", tz="UTC")),
        # Absent or null while the item has never been published.
        pa.field("last_published", pa.timestamp("us", tz="UTC")),
        pa.field("is_draft", pa.bool_()),
        pa.field("is_archived", pa.bool_()),
        # The complete fieldData object as compact, sort-keyed JSON so one
        # schema fits every collection's content model.
        pa.field("field_data", pa.string()),
        # Derived from last_updated (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

ITEMS_SPEC = StreamSpec(
    name="items",
    schema=ITEMS_SCHEMA,
    partition_by=("event_date",),
)
