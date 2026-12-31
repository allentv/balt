"""Fixed stream declarations for the Confluence connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "BLOGPOSTS_SCHEMA",
    "BLOGPOSTS_SPEC",
    "PAGES_SCHEMA",
    "PAGES_SPEC",
    "SPACES_SCHEMA",
    "SPACES_SPEC",
]

#: Shared row shape of the two CQL search streams (``pages`` and ``blogposts``).
_CONTENT_FIELDS = [
    pa.field("content_id", pa.string()),
    pa.field("title", pa.string()),
    pa.field("content_type", pa.string()),
    pa.field("status", pa.string()),
    pa.field("space_key", pa.string()),
    pa.field("space_name", pa.string()),
    pa.field("page_url", pa.string()),
    pa.field("last_modified", pa.timestamp("us", tz="UTC")),
    pa.field("event_date", pa.date32()),
]

PAGES_SCHEMA = pa.schema(_CONTENT_FIELDS)

BLOGPOSTS_SCHEMA = pa.schema(_CONTENT_FIELDS)

SPACES_SCHEMA = pa.schema(
    [
        pa.field("space_id", pa.string()),
        pa.field("space_key", pa.string()),
        pa.field("name", pa.string()),
        pa.field("space_type", pa.string()),
        pa.field("status", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

PAGES_SPEC = StreamSpec(
    name="pages",
    schema=PAGES_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("content_id",),
    partition_by=("event_date",),
)

BLOGPOSTS_SPEC = StreamSpec(
    name="blogposts",
    schema=BLOGPOSTS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("content_id",),
    partition_by=("event_date",),
)

SPACES_SPEC = StreamSpec(
    name="spaces",
    schema=SPACES_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("space_id",),
    partition_by=("event_date",),
)
