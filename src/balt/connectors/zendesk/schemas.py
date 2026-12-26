"""Fixed stream declarations for the Zendesk connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Column semantics:

- ``tickets`` — one row per Zendesk ticket from the incremental cursor
  export: the record ``id``, ``created_at``/``updated_at`` as microsecond-
  precision UTC timestamps, ``status``, the optional ``priority``/``subject``
  (null until set), the optional ``assignee_id``/``requester_id`` (null on
  unsolved tickets), and the derived ``event_date``.
- ``users`` — one row per Zendesk user: the record ``id``,
  ``created_at``/``updated_at`` as UTC timestamps, ``name``, ``role``, the
  optional ``email``/``active``, and the derived ``event_date``.

Declared columns missing from a successful response raise before any batch
is emitted; undeclared response fields (urls, ``custom_fields``, ``tags``,
``via``, …) are dropped.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["TICKETS_SCHEMA", "TICKETS_SPEC", "USERS_SCHEMA", "USERS_SPEC"]

TICKETS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("status", pa.string()),
        pa.field("priority", pa.string()),
        pa.field("subject", pa.string()),
        pa.field("assignee_id", pa.int64()),
        pa.field("requester_id", pa.int64()),
        # Derived from updated_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

TICKETS_SPEC = StreamSpec(
    name="tickets",
    schema=TICKETS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("id",),
    partition_by=("event_date",),
)

USERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("name", pa.string()),
        pa.field("email", pa.string()),
        pa.field("role", pa.string()),
        pa.field("active", pa.bool_()),
        # Derived from updated_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

USERS_SPEC = StreamSpec(
    name="users",
    schema=USERS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("id",),
    partition_by=("event_date",),
)
