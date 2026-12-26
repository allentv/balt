"""Fixed stream declaration for the SafetyCulture (Mitti) inspections feed.

The schema is module-level and explicit — never introspected from the feed —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent.

Column semantics (feed source field in parentheses):

- ``inspection_id`` (``id``) — the opaque vendor audit id (``audit_…``), kept
  as a string; the tie-breaker for deterministic ordering.
- ``name``, ``location`` — inspection title and site/location text.
- ``archived`` — whether the inspection is archived (the feed's
  ``archived=both`` flag keeps archived rows selectable).
- ``owner_id``/``owner_name``, ``author_id``/``author_name`` — the inspection
  owner and author.
- ``template_id``/``template_name`` — the template the inspection was run
  from; vendor ids are opaque strings.
- ``score``, ``max_score``, ``score_percentage`` — nullable ``float64``
  scoring fields; sparse on rows the feed omits them for.
- ``duration`` — ``int64`` seconds.
- ``created_at``, ``modified_at``, ``date_completed``, ``conducted_on`` —
  RFC 3339 values parsed as ``timestamp[us, tz="UTC"]``; ``modified_at`` is
  the window column and required per row.
- ``event_date`` — UTC date derived from ``modified_at``; the partition
  column.

Undeclared feed fields (``document_no``, ``web_report_link``,
``organisation_id``, ``personnel``, ``date_modified``, …) are dropped: a
declared field missing from a successful response raises before any batch is
emitted, while record-level sparsity on nullable fields emits NULL.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["INSPECTIONS_SCHEMA", "INSPECTIONS_SPEC"]

INSPECTIONS_SCHEMA = pa.schema(
    [
        pa.field("inspection_id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("archived", pa.bool_()),
        pa.field("owner_id", pa.string()),
        pa.field("owner_name", pa.string()),
        pa.field("author_id", pa.string()),
        pa.field("author_name", pa.string()),
        pa.field("template_id", pa.string()),
        pa.field("template_name", pa.string()),
        pa.field("score", pa.float64()),
        pa.field("max_score", pa.float64()),
        pa.field("score_percentage", pa.float64()),
        pa.field("duration", pa.int64()),
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        pa.field("modified_at", pa.timestamp("us", tz="UTC")),
        pa.field("date_completed", pa.timestamp("us", tz="UTC")),
        pa.field("conducted_on", pa.timestamp("us", tz="UTC")),
        pa.field("location", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

INSPECTIONS_SPEC = StreamSpec(
    name="inspections",
    schema=INSPECTIONS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("inspection_id",),
    partition_by=("event_date",),
)
