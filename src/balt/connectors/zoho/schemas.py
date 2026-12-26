"""Fixed stream schema for Zoho module records: one ``StreamSpec`` per configured module.

The schema is declared once at module level and never introspected from the
source — every Zoho CRM module exposes the ``Id``/``Created_Time``/
``Modified_Time`` system fields, so one generic record schema covers every
bound stream. Every timestamp field uses ``tz="UTC"`` and the derived
``event_date`` (UTC date of the configured date field) is the partition column,
so ``overwrite_partition`` loads keyed on the window's partition column stay
idempotent.

Column semantics:

- ``id`` — the Zoho record id (``Id``), the API's numeric id as a string.
- ``created_time`` — ``Created_Time`` parsed as a UTC timestamp.
- ``modified_time`` — ``Modified_Time`` parsed as a UTC timestamp.
- ``event_date`` — UTC date derived from the configured date field
  (``Modified_Time`` by default, ``Created_Time`` when selected); the
  partition column.

Declared columns missing from a successful response raise before any batch is
emitted; undeclared response fields (module fields, ``Owner`` metadata) are
dropped.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["ZOHO_RECORD_SCHEMA", "records_stream_spec"]

ZOHO_RECORD_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("created_time", pa.timestamp("us", tz="UTC")),
        pa.field("modified_time", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)


def records_stream_spec(name: str) -> StreamSpec:
    """The fixed ``StreamSpec`` for stream ``name`` — one per configured Zoho module."""
    return StreamSpec(
        name=name,
        schema=ZOHO_RECORD_SCHEMA,
        write_mode="overwrite_partition",
        partition_by=("event_date",),
    )
