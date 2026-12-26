"""Fixed stream declaration for the Intercom connector.

The schema is module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field (parsed from Intercom's UNIX seconds),
a derived ``event_date`` partition column, and the default
``overwrite_partition`` write mode keyed on it so window re-extraction stays
idempotent.

Column semantics:

- ``id`` — the conversation id.
- ``created_at``, ``updated_at`` — UNIX seconds as ``timestamp[us, tz=UTC]``;
  ``updated_at`` drives the window and the derived partition column.
- ``state``, ``open``, ``read``, ``priority`` — conversation flags.
- ``title`` — nullable; absent from a conversation emits NULL.
- ``admin_assignee_id``, ``team_assignee_id`` — nullable assignee ids.
- ``source_type`` — ``source.type`` of the conversation's first message.
- ``contact_ids`` — ids of the conversation's contacts
  (``contacts.contacts[].id``); nested contact attributes are never read.
- ``waiting_since``, ``snoozed_until`` — nullable UNIX-second timestamps.
- ``event_date`` — UTC date derived from ``updated_at``; the partition column.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["CONVERSATIONS_SCHEMA", "CONVERSATIONS_SPEC"]

CONVERSATIONS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("state", pa.string()),
        pa.field("open", pa.bool_()),
        pa.field("read", pa.bool_()),
        pa.field("priority", pa.string()),
        pa.field("title", pa.string()),
        pa.field("admin_assignee_id", pa.int64()),
        pa.field("team_assignee_id", pa.int64()),
        pa.field("source_type", pa.string()),
        pa.field("contact_ids", pa.list_(pa.string())),
        pa.field("waiting_since", pa.timestamp("us", tz="UTC")),
        pa.field("snoozed_until", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

CONVERSATIONS_SPEC = StreamSpec(
    name="conversations",
    schema=CONVERSATIONS_SCHEMA,
    partition_by=("event_date",),
)
