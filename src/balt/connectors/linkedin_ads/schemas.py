"""Fixed stream schemas for the LinkedIn Ads connector.

Schemas are module-level and explicit — never introspected from the API (the
postgres/fireworks house pattern, AGENTS.md "Schema Definition"): every
declared column maps to a field the Ad Analytics ``fields`` projection
requests, and ``date`` (the UTC calendar day of each element's ``dateRange``)
is the ``partition_by`` column of the default ``overwrite_partition`` write
mode so window re-extraction stays idempotent.

``campaigns`` (``pivot=CAMPAIGN``) and ``creatives`` (``pivot=CREATIVE``)
share this identical daily row shape: the entity identity column
``pivot_values`` holds the response's campaign/creative URN list joined
comma-separated, counts are ``int64``, and ``cost_in_local_currency`` is the
floating-point local-currency cost. Absent days produce no row — nothing is
synthesized.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["ANALYTICS_SCHEMA", "CAMPAIGNS_SPEC", "CREATIVES_SPEC"]

ANALYTICS_SCHEMA = pa.schema(
    [
        # UTC calendar day of the element's dateRange.start; window partition column.
        pa.field("date", pa.date32()),
        # The response's pivotValues list joined "," (campaign/creative URN).
        pa.field("pivot_values", pa.string()),
        pa.field("impressions", pa.int64()),
        pa.field("clicks", pa.int64()),
        pa.field("cost_in_local_currency", pa.float64()),
    ]
)

CAMPAIGNS_SPEC = StreamSpec(
    name="campaigns",
    schema=ANALYTICS_SCHEMA,
    partition_by=("date",),
)

CREATIVES_SPEC = StreamSpec(
    name="creatives",
    schema=ANALYTICS_SCHEMA,
    partition_by=("date",),
)
