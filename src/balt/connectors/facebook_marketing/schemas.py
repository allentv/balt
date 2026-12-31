"""Fixed stream declarations for the Facebook Marketing connector.

Three object-metadata streams over the Graph API (none of them insights):
``custom_audiences`` (``/act_<id>/customaudiences``), ``ad_sets``
(``/act_<id>/adsets``), and ``creatives`` (creative usage read through
``/act_<id>/ads`` with a ``creative{...}`` field expansion, windowed on the
owning ad's ``created_time`` because ``AdCreative`` has no creation time).

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "AD_SETS_SCHEMA",
    "AD_SETS_SPEC",
    "CREATIVES_SCHEMA",
    "CREATIVES_SPEC",
    "CUSTOM_AUDIENCES_SCHEMA",
    "CUSTOM_AUDIENCES_SPEC",
]

CUSTOM_AUDIENCES_SCHEMA = pa.schema(
    [
        pa.field("audience_id", pa.string()),
        pa.field("audience_name", pa.string()),
        # Nullable-by-value: the Graph API reports empty descriptions as null.
        pa.field("description", pa.string()),
        pa.field("subtype", pa.string()),
        pa.field("audience_size", pa.int64()),
        # Window column: source ``time_created`` (epoch seconds).
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        # Derived from created_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

CUSTOM_AUDIENCES_SPEC = StreamSpec(
    name="custom_audiences",
    schema=CUSTOM_AUDIENCES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

AD_SETS_SCHEMA = pa.schema(
    [
        pa.field("ad_set_id", pa.string()),
        pa.field("ad_set_name", pa.string()),
        pa.field("campaign_id", pa.string()),
        # Nullable-by-value: status may be reported as null.
        pa.field("configured_status", pa.string()),
        # Window column: source ``created_time`` (ISO 8601).
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        # Derived from created_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

AD_SETS_SPEC = StreamSpec(
    name="ad_sets",
    schema=AD_SETS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)

CREATIVES_SCHEMA = pa.schema(
    [
        pa.field("creative_id", pa.string()),
        pa.field("ad_id", pa.string()),
        # Nullable-by-value: creative text fields are often empty.
        pa.field("creative_name", pa.string()),
        pa.field("status", pa.string()),
        pa.field("title", pa.string()),
        pa.field("body", pa.string()),
        pa.field("object_type", pa.string()),
        # Window column: the owning ad's ``created_time`` (ISO 8601), since
        # the AdCreative object exposes no creation time of its own.
        pa.field("created_at", pa.timestamp("us", tz="UTC")),
        # Derived from created_at (UTC date); never requested from the API.
        pa.field("event_date", pa.date32()),
    ]
)

CREATIVES_SPEC = StreamSpec(
    name="creatives",
    schema=CREATIVES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
