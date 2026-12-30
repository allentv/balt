"""Fixed stream declarations for the Productboard connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

All three streams share one shape: the Productboard system columns plus a
``fields`` string column carrying each record's workspace-configured fields
as canonical JSON (design.md Decision 5).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "FEATURES_SCHEMA",
    "FEATURES_SPEC",
    "ITEMS_SCHEMA",
    "ITEMS_SPEC",
    "NOTES_SCHEMA",
    "NOTES_SPEC",
]

#: Shared projection of a Productboard record: the system columns documented
#: as always present, the canonical-JSON ``fields`` column for everything
#: workspace-configured, and the derived ``event_date`` partition column.
_STREAM_FIELDS = (
    pa.field("id", pa.string()),
    pa.field("type", pa.string()),
    pa.field("created_at", pa.timestamp("us", tz="UTC")),
    pa.field("updated_at", pa.timestamp("us", tz="UTC")),
    pa.field("fields", pa.string()),
    pa.field("event_date", pa.date32()),
)

#: ``features`` — entity types ``feature`` and ``subfeature``, windowed on
#: the entity's ``updatedAt``.
FEATURES_SCHEMA = pa.schema(_STREAM_FIELDS)

#: ``items`` — entity types ``product`` and ``component`` (the v2 API has no
#: ``/items`` resource), same shape as ``features``.
ITEMS_SCHEMA = pa.schema(_STREAM_FIELDS)

#: ``notes`` — customer feedback notes, windowed on the note's ``createdAt``.
NOTES_SCHEMA = pa.schema(_STREAM_FIELDS)

FEATURES_SPEC = StreamSpec(
    name="features",
    schema=FEATURES_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

ITEMS_SPEC = StreamSpec(
    name="items",
    schema=ITEMS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

NOTES_SPEC = StreamSpec(
    name="notes",
    schema=NOTES_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)
