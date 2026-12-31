"""Fixed stream declarations for the ConvertKit (Kit) connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["CAMPAIGNS_SCHEMA", "CAMPAIGNS_SPEC", "SUBSCRIBERS_SCHEMA", "SUBSCRIBERS_SPEC"]

SUBSCRIBERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("email_address", pa.string()),
        pa.field("state", pa.string()),
        pa.field("first_name", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

SUBSCRIBERS_SPEC = StreamSpec(
    name="subscribers",
    schema=SUBSCRIBERS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

#: Kit v4 lists broadcasts (its name for email campaigns) at ``GET /v4/broadcasts``.
CAMPAIGNS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("subject", pa.string()),
        pa.field("status", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("send_at", pa.timestamp("us", tz="UTC")),
        pa.field("published_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

CAMPAIGNS_SPEC = StreamSpec(
    name="campaigns",
    schema=CAMPAIGNS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
