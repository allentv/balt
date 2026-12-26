"""Fixed stream schema for Slack channel messages: one ``StreamSpec`` per configured channel.

The schema is declared once at module level and never introspected from the
source. Every timestamp field uses ``tz="UTC"`` and the derived ``event_date``
(UTC date of ``ts``) is the partition column, so ``overwrite_partition`` loads
keyed on the window's partition column stay idempotent.

Column semantics:

- ``ts`` — the raw Slack ``ts`` string, kept verbatim for exact round-trips.
- ``ts_utc`` — ``ts`` parsed as a microsecond-precision UTC timestamp.
- ``event_date`` — UTC date derived from ``ts_utc``; the partition column.
- ``channel_id`` — the bound Slack channel id (from the stream binding).
- ``user``, ``text``, ``type`` — required message fields (declared but absent
  from the response raises before any batch is emitted).
- ``thread_ts``, ``reply_count`` — nullable, sparse fields: absent from a
  message emits NULL.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["SLACK_MESSAGES_SCHEMA", "messages_stream_spec"]

SLACK_MESSAGES_SCHEMA = pa.schema(
    [
        pa.field("ts", pa.string()),
        pa.field("user", pa.string()),
        pa.field("text", pa.string()),
        pa.field("thread_ts", pa.string()),
        pa.field("reply_count", pa.int64()),
        pa.field("type", pa.string()),
        pa.field("channel_id", pa.string()),
        pa.field("ts_utc", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)


def messages_stream_spec(name: str) -> StreamSpec:
    """The fixed ``StreamSpec`` for stream ``name`` — one per configured channel."""
    return StreamSpec(name=name, schema=SLACK_MESSAGES_SCHEMA, partition_by=("event_date",))
