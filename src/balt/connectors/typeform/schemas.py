"""Fixed stream schema for Typeform form responses: one ``StreamSpec`` per configured form.

The schema is declared once at module level and never introspected from the
source. Every timestamp field uses ``tz="UTC"`` and the derived ``event_date``
(UTC date of ``submitted_at``) is the partition column, so
``overwrite_partition`` loads keyed on the window's partition column stay
idempotent.

Column semantics:

- ``response_id`` — the Typeform response id (dedupe key and tie-breaker).
- ``submitted_at`` — when the response was submitted, parsed as a
  microsecond-precision UTC timestamp; drives the window filter.
- ``landed_at`` — nullable, sparse field: absent from a response emits NULL.
- ``answers_json`` — the response's ``answers`` serialized as canonical JSON
  (sorted keys) so reruns of an unchanged payload are byte-identical.
- ``event_date`` — UTC date derived from ``submitted_at``; the partition column.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["TYPEFORM_RESPONSES_SCHEMA", "responses_stream_spec"]

TYPEFORM_RESPONSES_SCHEMA = pa.schema(
    [
        pa.field("response_id", pa.string()),
        pa.field("submitted_at", pa.timestamp("us", tz="UTC")),
        pa.field("landed_at", pa.timestamp("us", tz="UTC")),
        pa.field("answers_json", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)


def responses_stream_spec(name: str) -> StreamSpec:
    """The fixed ``StreamSpec`` for stream ``name`` — one per configured form."""
    return StreamSpec(name=name, schema=TYPEFORM_RESPONSES_SCHEMA, partition_by=("event_date",))
