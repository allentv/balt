"""Fixed stream declarations for the Auth0 connector.

Schemas are module-level and explicit — never introspected from the tenant —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

Both streams are fully nullable: a declared column absent from only some
records of a page emits NULL for those rows (JSON-absent ≡ SQL NULL).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["LOGS_SCHEMA", "LOGS_SPEC", "USERS_SCHEMA", "USERS_SPEC"]

#: Fixed projection of an Auth0 user (OpenAPI ``UserResponseSchema`` core
#: profile attributes) plus the derived ``event_date`` partition column.
USERS_SCHEMA = pa.schema(
    [
        pa.field("user_id", pa.string()),
        pa.field("email", pa.string()),
        pa.field("email_verified", pa.bool_()),
        pa.field("name", pa.string()),
        pa.field("nickname", pa.string()),
        pa.field("picture", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("logins_count", pa.int64()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``users`` stream: windowed on the immutable ``created_at``, partitioned
#: by the derived ``event_date`` with the default ``overwrite_partition`` mode.
USERS_SPEC = StreamSpec(
    name="users",
    schema=USERS_SCHEMA,
    partition_by=("event_date",),
)

#: Fixed projection of an Auth0 tenant log event (OpenAPI ``Log`` common
#: fields) plus the derived ``event_date`` partition column.
LOGS_SCHEMA = pa.schema(
    [
        pa.field("log_id", pa.string()),
        pa.field("date", pa.timestamp("us", tz="UTC")),
        pa.field("type", pa.string()),
        pa.field("description", pa.string()),
        pa.field("connection", pa.string()),
        pa.field("client_name", pa.string()),
        pa.field("user_id", pa.string()),
        pa.field("ip", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``logs`` stream: windowed on the immutable log ``date``, partitioned
#: by the derived ``event_date`` with the default ``overwrite_partition`` mode.
LOGS_SPEC = StreamSpec(
    name="logs",
    schema=LOGS_SCHEMA,
    partition_by=("event_date",),
)
