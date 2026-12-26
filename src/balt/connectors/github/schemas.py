"""Fixed stream declarations for the GitHub connector.

Schemas are declared here, never introspected from the API: every field is
explicit, every timestamp uses ``tz="UTC"`` (GitHub's ISO 8601 fields arrive
in UTC), and the ``issues`` stream derives ``event_date`` (the UTC date of
``updated_at``) so writers can partition on it.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["ISSUES_SCHEMA", "ISSUES_SPEC"]

#: Fixed projection of a GitHub issue: scalars from the issue object, nested
#: ``user.login`` flattened into ``author_login``, label/assignee names as
#: string lists, plus the derived ``repository`` and ``event_date`` columns.
ISSUES_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("number", pa.int64()),
        pa.field("title", pa.string()),
        pa.field("state", pa.string()),
        pa.field("state_reason", pa.string()),
        pa.field("body", pa.string()),
        pa.field("author_login", pa.string()),
        pa.field("labels", pa.list_(pa.string())),
        pa.field("assignees", pa.list_(pa.string())),
        pa.field("comments", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
        pa.field("closed_at", pa.timestamp("us", tz="UTC")),
        pa.field("html_url", pa.string()),
        pa.field("repository", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The single ``issues`` stream: windowed on ``updated_at``, partitioned by
#: the derived ``event_date`` with the default ``overwrite_partition`` mode.
ISSUES_SPEC = StreamSpec(
    name="issues",
    schema=ISSUES_SCHEMA,
    partition_by=("event_date",),
)
