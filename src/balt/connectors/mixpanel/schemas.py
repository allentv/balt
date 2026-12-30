"""Fixed stream declarations for the Mixpanel connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

The single ``events`` stream mirrors Mixpanel's Raw Event Export line shape:
``event`` (name), ``time`` from ``properties.time`` (millisecond epoch, exact
because the request sets ``time_in_ms=true``), the identity columns
``distinct_id``/``insert_id`` (from ``$insert_id``), the optional
``session_id`` (from ``$session_id``), the raw properties bag re-serialized as
compact JSON, and the derived ``event_date``. Undeclared properties never
widen the schema — event schemas are unbounded (design Decision 6).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["EVENTS_SCHEMA", "EVENTS_SPEC"]

EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event", pa.string()),
        pa.field("time", pa.timestamp("us", tz="UTC")),
        pa.field("distinct_id", pa.string()),
        pa.field("insert_id", pa.string()),
        pa.field("session_id", pa.string()),
        pa.field("properties", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

EVENTS_SPEC = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
