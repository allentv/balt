"""Fixed stream declarations for the Okta connector.

Schemas are declared here, never introspected from the API: every field is
explicit, every timestamp uses ``tz="UTC"``, and both streams derive
``event_date`` (the UTC date of the stream's window field) so writers can
partition on it. Nested Okta objects are flattened at declaration time
(``profile.login`` -> ``login``, ``outcome.result`` -> ``outcome_result``,
``client.ipAddress`` -> ``client_ip``); undeclared payload baggage
(``credentials``, ``target[]``, ``links``, …) is dropped at projection.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["LOGS_SCHEMA", "LOGS_SPEC", "USERS_SCHEMA", "USERS_SPEC"]

#: Fixed projection of an Okta user: top-level identity/status fields,
#: ``profile`` flattened into declared columns, plus the derived
#: ``event_date`` partition column (UTC date of ``created``).
USERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("status", pa.string()),
        pa.field("created", pa.timestamp("us", tz="UTC")),
        pa.field("activated", pa.timestamp("us", tz="UTC")),
        pa.field("statusChanged", pa.timestamp("us", tz="UTC")),
        pa.field("lastUpdated", pa.timestamp("us", tz="UTC")),
        pa.field("login", pa.string()),
        pa.field("email", pa.string()),
        pa.field("firstName", pa.string()),
        pa.field("lastName", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``users`` stream: windowed on the immutable ``created`` timestamp,
#: partitioned by the derived ``event_date`` with the default
#: ``overwrite_partition`` mode.
USERS_SPEC = StreamSpec(
    name="users",
    schema=USERS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

#: Fixed projection of a System Log event: identity/timing fields plus the
#: nested ``outcome``/``actor``/``client`` objects flattened into declared
#: columns, plus the derived ``event_date`` partition column (UTC date of
#: ``published``).
LOGS_SCHEMA = pa.schema(
    [
        pa.field("uuid", pa.string()),
        pa.field("published", pa.timestamp("us", tz="UTC")),
        pa.field("eventType", pa.string()),
        pa.field("displayMessage", pa.string()),
        pa.field("severity", pa.string()),
        pa.field("outcome_result", pa.string()),
        pa.field("actor_id", pa.string()),
        pa.field("actor_type", pa.string()),
        pa.field("actor_alternate_id", pa.string()),
        pa.field("actor_display_name", pa.string()),
        pa.field("client_ip", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``logs`` stream: windowed on the System Log's own immutable ordering
#: key ``published``, partitioned by the derived ``event_date``.
LOGS_SPEC = StreamSpec(
    name="logs",
    schema=LOGS_SCHEMA,
    primary_key=("uuid",),
    partition_by=("event_date",),
)
