"""Fixed schemas for the Twilio usage-record and message streams.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

``usage_records`` rows are daily aggregates: ``start_date``/``end_date`` are
GMT days materialized as UTC midnight — the row timestamp the half-open
window filter applies to. ``messages`` rows carry RFC 2822 GMT timestamps;
``date_sent`` is the window column (the Messages list exposes no
``DateCreated`` filter), while ``date_created`` is carried as a declared
column only. String-encoded prices and counts are converted to the declared
numeric types at extraction time.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["MESSAGES_SCHEMA", "MESSAGES_SPEC", "USAGE_RECORDS_SCHEMA", "USAGE_RECORDS_SPEC"]

USAGE_RECORDS_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string()),
        pa.field("description", pa.string()),
        pa.field("start_date", pa.timestamp("us", tz="UTC")),
        pa.field("end_date", pa.timestamp("us", tz="UTC")),
        pa.field("count", pa.int64()),
        pa.field("price", pa.float64()),
        pa.field("price_unit", pa.string()),
        # Derived from start_date (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

USAGE_RECORDS_SPEC = StreamSpec(
    name="usage_records",
    schema=USAGE_RECORDS_SCHEMA,
    partition_by=("event_date",),
)

MESSAGES_SCHEMA = pa.schema(
    [
        pa.field("sid", pa.string()),
        pa.field("date_created", pa.timestamp("us", tz="UTC")),
        pa.field("date_sent", pa.timestamp("us", tz="UTC")),
        pa.field("from", pa.string()),
        pa.field("to", pa.string()),
        pa.field("direction", pa.string()),
        pa.field("status", pa.string()),
        pa.field("body", pa.string()),
        pa.field("price", pa.float64()),
        pa.field("num_segments", pa.int64()),
        pa.field("error_code", pa.int64()),
        pa.field("error_message", pa.string()),
        # Derived from date_sent (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

MESSAGES_SPEC = StreamSpec(
    name="messages",
    schema=MESSAGES_SCHEMA,
    partition_by=("event_date",),
)
