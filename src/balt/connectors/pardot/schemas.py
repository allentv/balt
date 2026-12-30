"""Fixed stream schema for Pardot (Account Engagement) v5 object records.

The schema is declared once at module level and never introspected from the
source: every v5 object collection exposes ``id``, ``createdAt``, and
``updatedAt``, so one ``StreamSpec`` factory serves any caller-bound
collection. Every timestamp field uses ``tz="UTC"`` and the derived
``event_date`` (UTC date of the configured date field) is the partition
column, so ``overwrite_partition`` loads keyed on the window's partition
column stay idempotent.

Column semantics:

- ``id`` — the v5 object record id, an integer, carried verbatim.
- ``created_at`` — ``createdAt`` parsed as a microsecond-precision UTC
  timestamp.
- ``updated_at`` — ``updatedAt`` parsed as a microsecond-precision UTC
  timestamp.
- ``event_date`` — UTC date derived from the configured date field
  (``updatedAt`` by default, ``createdAt`` when selected); the partition
  column.

Declared columns missing from a successful response raise before any batch
is emitted; undeclared response fields are dropped.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["PARDOT_RECORD_SCHEMA", "records_stream_spec"]

PARDOT_RECORD_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)


def records_stream_spec(name: str) -> StreamSpec:
    """The fixed ``StreamSpec`` for stream ``name`` — one per configured collection."""
    return StreamSpec(
        name=name,
        schema=PARDOT_RECORD_SCHEMA,
        write_mode="overwrite_partition",
        partition_by=("event_date",),
    )
