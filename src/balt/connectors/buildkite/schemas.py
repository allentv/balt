"""Fixed stream declarations for the Buildkite connector.

Schemas are declared here, never introspected from the API: every field is
explicit, every timestamp uses ``tz="UTC"``, and the ``builds`` stream derives
``event_date`` (the UTC date of ``created_at``) so writers can partition on it.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["BUILDS_SCHEMA", "BUILDS_SPEC"]

#: Fixed projection of a Buildkite build: scalars from the build object,
#: nested ``pipeline``/``creator`` flattened into declared columns, plus the
#: derived ``event_date`` partition column.
BUILDS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("number", pa.string()),
        pa.field("state", pa.string()),
        pa.field("message", pa.string()),
        pa.field("web_url", pa.string()),
        pa.field("branch", pa.string()),
        pa.field("sha", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("started_at", pa.timestamp("us", tz="UTC")),
        pa.field("finished_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("pipeline.slug", pa.string()),
        pa.field("creator.name", pa.string()),
        pa.field("creator.email", pa.string()),
    ]
)

#: The single ``builds`` stream: windowed on ``created_at``, partitioned by
#: the derived ``event_date`` with the default ``overwrite_partition`` mode.
BUILDS_SPEC = StreamSpec(
    name="builds",
    schema=BUILDS_SCHEMA,
    partition_by=("event_date",),
)
