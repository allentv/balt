"""Fixed stream declarations for the Jenkins connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["BUILDS_SCHEMA", "BUILDS_SPEC"]

#: Fixed projection of a Jenkins build: the declared envelope of the remote
#: access API's ``allBuilds`` entries (flat export of ``hudson.model.Run``),
#: the source job name as ``job``, and the derived ``event_date``.
BUILDS_SCHEMA = pa.schema(
    [
        pa.field("job", pa.string()),
        pa.field("number", pa.int64()),
        pa.field("id", pa.string()),
        pa.field("display_name", pa.string()),
        pa.field("result", pa.string()),
        pa.field("building", pa.bool_()),
        pa.field("timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("duration_ms", pa.int64()),
        pa.field("url", pa.string()),
        pa.field("description", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The single ``builds`` stream: windowed on ``timestamp`` (epoch milliseconds
#: -> UTC), partitioned by the derived ``event_date`` with the default
#: ``overwrite_partition`` mode.
BUILDS_SPEC = StreamSpec(
    name="builds",
    schema=BUILDS_SCHEMA,
    partition_by=("event_date",),
)
