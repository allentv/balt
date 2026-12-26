"""Fixed stream declarations for the Jira connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["ISSUES_SCHEMA", "ISSUES_SPEC"]

ISSUES_SCHEMA = pa.schema(
    [
        pa.field("issue_key", pa.string()),
        pa.field("summary", pa.string()),
        pa.field("issue_type", pa.string()),
        pa.field("status", pa.string()),
        pa.field("priority", pa.string()),
        pa.field("assignee", pa.string()),
        pa.field("reporter", pa.string()),
        pa.field("resolution", pa.string()),
        pa.field("created", pa.timestamp("us", tz="UTC")),
        pa.field("updated", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
    ]
)

ISSUES_SPEC = StreamSpec(
    name="issues",
    schema=ISSUES_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("issue_key",),
    partition_by=("event_date",),
)
