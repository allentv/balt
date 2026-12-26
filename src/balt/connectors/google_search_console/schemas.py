"""Fixed stream declarations for the Google Search Console connector.

Schemas are declared here, never introspected from the API: every field is
explicit, and the ``date`` dimension becomes ``event_date`` — the source's
America/Los_Angeles calendar date — so writers can partition on it.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["SEARCH_ANALYTICS_SCHEMA", "SEARCH_ANALYTICS_SPEC"]

#: Fixed projection of a search-analytics row: the requested dimensions
#: (``date`` maps to ``event_date``) plus the click/impression metrics, all
#: nullable. Undeclared response fields (``responseAggregationType``,
#: ``metadata``, ...) are dropped.
SEARCH_ANALYTICS_SCHEMA = pa.schema(
    [
        pa.field("event_date", pa.date32()),
        pa.field("query", pa.string()),
        pa.field("page", pa.string()),
        pa.field("country", pa.string()),
        pa.field("device", pa.string()),
        pa.field("clicks", pa.float64()),
        pa.field("impressions", pa.float64()),
        pa.field("ctr", pa.float64()),
        pa.field("position", pa.float64()),
    ]
)

#: The single ``search_analytics`` stream: windowed on the row's PT date-bucket
#: start, partitioned by ``event_date`` with the default
#: ``overwrite_partition`` mode so reruns stay idempotent.
SEARCH_ANALYTICS_SPEC = StreamSpec(
    name="search_analytics",
    schema=SEARCH_ANALYTICS_SCHEMA,
    partition_by=("event_date",),
)
