"""Fixed stream declarations for the Workday connector.

Schemas are module-level and explicit — never introspected from the report
(no XSD, metadata, or field-list calls): every field is declared, ``Hire_Date``
uses ``tz="UTC"``, and the ``workers`` stream derives ``event_date`` (the UTC
date of ``Hire_Date``) so writers can partition on it (the AGENTS.md
schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["WORKERS_SCHEMA", "WORKERS_SPEC"]

#: Fixed projection of one Workday HCM worker row: the six required report
#: output keys (the tenant-side report contract, documented in ``README.md``)
#: plus the derived ``event_date`` partition column.
WORKERS_SCHEMA = pa.schema(
    [
        pa.field("Employee_ID", pa.string()),
        pa.field("Legal_First_Name", pa.string()),
        pa.field("Legal_Last_Name", pa.string()),
        pa.field("Hire_Date", pa.timestamp("us", tz="UTC")),
        pa.field("Worker_Status", pa.string()),
        pa.field("Business_Title", pa.string()),
        pa.field("event_date", pa.date32()),
    ]
)

#: The single ``workers`` stream: windowed on the immutable ``Hire_Date``
#: column and partitioned by the derived ``event_date`` with the default
#: ``overwrite_partition`` mode, so reruns and backfills stay idempotent.
WORKERS_SPEC = StreamSpec(
    name="workers",
    schema=WORKERS_SCHEMA,
    partition_by=("event_date",),
)
