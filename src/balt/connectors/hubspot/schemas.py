"""Fixed schemas for HubSpot CRM streams.

Schemas are explicit and never introspected from the API: every timestamp is
tz-aware UTC, and ``event_date`` (the UTC date of ``last_modified_date``) is
derived at extraction time so ``overwrite_partition`` loads stay idempotent
per partition.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["CONTACTS_SCHEMA", "CONTACTS_SPEC"]

CONTACTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string()),
        pa.field("email", pa.string()),
        pa.field("firstname", pa.string()),
        pa.field("lastname", pa.string()),
        pa.field("lifecyclestage", pa.string()),
        pa.field("created_date", pa.timestamp("us", tz="UTC")),
        pa.field("last_modified_date", pa.timestamp("us", tz="UTC")),
        # Derived from last_modified_date (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

CONTACTS_SPEC = StreamSpec(
    name="contacts",
    schema=CONTACTS_SCHEMA,
    primary_key=("id",),
    partition_by=("event_date",),
)
