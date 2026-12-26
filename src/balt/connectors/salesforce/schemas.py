"""Fixed stream schema for Salesforce sObject records: one ``StreamSpec`` per configured object.

The schema is declared once at module level and never introspected from the
source. Every timestamp field uses ``tz="UTC"`` and the derived ``event_date``
(UTC date of the configured date field) is the partition column, so
``overwrite_partition`` loads keyed on the window's partition column stay
idempotent.

Column semantics:

- ``id`` — the sObject record id (``Id``), verbatim.
- ``created_date`` — ``CreatedDate`` parsed as a microsecond-precision UTC
  timestamp.
- ``last_modified_date`` — ``LastModifiedDate`` parsed as a microsecond-precision
  UTC timestamp.
- ``event_date`` — UTC date derived from the configured date field
  (``LastModifiedDate`` by default, ``CreatedDate`` when selected); the
  partition column.

Declared columns missing from a successful response raise before any batch is
emitted; undeclared response fields (custom fields, ``attributes`` metadata)
are dropped.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["SALESFORCE_RECORDS_SCHEMA", "records_stream_spec"]

SALESFORCE_RECORDS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("created_date", pa.timestamp("us", tz="UTC")),
        pa.field("last_modified_date", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)


def records_stream_spec(name: str) -> StreamSpec:
    """The fixed ``StreamSpec`` for stream ``name`` — one per configured sObject."""
    return StreamSpec(
        name=name,
        schema=SALESFORCE_RECORDS_SCHEMA,
        write_mode="overwrite_partition",
        partition_by=("event_date",),
    )
