"""Fixed stream declarations for the Vercel connector.

Schemas are module-level and explicit — never introspected from the API —
with ``tz="UTC"`` on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["DEPLOYMENTS_SCHEMA", "DEPLOYMENTS_SPEC", "PROJECTS_SCHEMA", "PROJECTS_SPEC"]

#: Fixed projection of a Vercel deployment (``GET /v7/deployments``): scalars
#: from the deployment object — ``url``/``state``/``target``/``ready_at`` are
#: nullable (an incomplete deployment carries ``null``) — plus the derived
#: ``event_date`` partition column.
DEPLOYMENTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("project_id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("url", pa.string()),
        pa.field("ready_state", pa.string()),
        pa.field("state", pa.string()),
        pa.field("target", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("ready_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``deployments`` stream: windowed on the immutable ``created`` timestamp
#: (exposed as ``created_at``), partitioned by the derived ``event_date``.
DEPLOYMENTS_SPEC = StreamSpec(
    name="deployments",
    schema=DEPLOYMENTS_SCHEMA,
    partition_by=("event_date",),
)

#: Fixed projection of a Vercel project (``GET /v10/projects``): scalars from
#: the project object — ``framework`` and ``createdAt`` are optional in the
#: API — plus the derived ``event_date`` partition column.
PROJECTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("account_id", pa.string()),
        pa.field("framework", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: The ``projects`` stream: windowed on the immutable ``createdAt`` timestamp
#: (exposed as ``created_at``), partitioned by the derived ``event_date``.
PROJECTS_SPEC = StreamSpec(
    name="projects",
    schema=PROJECTS_SCHEMA,
    partition_by=("event_date",),
)
