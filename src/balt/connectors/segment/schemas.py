"""Fixed stream declarations for the Segment connector.

Schemas are declared here, never introspected from the API: every field is
explicit, every timestamp uses ``tz="UTC"``, and both streams derive
``event_date`` (the UTC date of ``updated_at``) so writers can partition on
it and ``overwrite_partition`` loads stay idempotent.

- ``TRACKING_PLANS_SPEC`` — the fixed workspace-wide ``tracking_plans`` stream
  (primary key ``id``).
- ``TRACKING_PLAN_RULES_SPEC`` — the shared rules schema; the connector binds
  it to one caller-named stream per tracking plan via
  ``rules_stream_spec(name)`` (slack's ``messages_stream_spec`` pattern). A
  rule has no stable id in the response (``version`` mutates), so the rules
  stream sets no ``primary_key`` and relies on ``overwrite_partition``.
"""

from dataclasses import replace

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "TRACKING_PLAN_RULES_SCHEMA",
    "TRACKING_PLAN_RULES_SPEC",
    "TRACKING_PLANS_SCHEMA",
    "TRACKING_PLANS_SPEC",
    "rules_stream_spec",
]

#: Fixed projection of a Segment Tracking Plan: declared plan columns plus the
#: derived ``event_date`` partition column (UTC date of the window field
#: ``updated_at``).
TRACKING_PLANS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("slug", pa.string()),
        pa.field("description", pa.string()),
        pa.field("type", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: The fixed workspace stream: windowed on ``updated_at``, partitioned by the
#: derived ``event_date``, keyed on the unique ``tp_…`` id.
TRACKING_PLANS_SPEC = StreamSpec(
    name="tracking_plans",
    schema=TRACKING_PLANS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)

#: Fixed projection of one Tracking Plan validation rule. ``plan_id`` carries
#: the bound plan for provenance; ``json_schema`` travels as a canonical-JSON
#: string column so nested schema shape changes are data, not drift.
TRACKING_PLAN_RULES_SCHEMA = pa.schema(
    [
        pa.field("plan_id", pa.string()),
        pa.field("type", pa.string()),
        pa.field("key", pa.string()),
        pa.field("version", pa.string()),
        pa.field("json_schema", pa.string()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("deprecated_at", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

#: The shared rules spec (declared once, bound per plan at extract time).
TRACKING_PLAN_RULES_SPEC = StreamSpec(
    name="tracking_plan_rules",
    schema=TRACKING_PLAN_RULES_SCHEMA,
    partition_by=("event_date",),
)


def rules_stream_spec(name: str) -> StreamSpec:
    """The fixed rules ``StreamSpec`` bound to stream ``name`` (one per plan)."""
    return replace(TRACKING_PLAN_RULES_SPEC, name=name)
