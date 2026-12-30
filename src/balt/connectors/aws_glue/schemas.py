"""Fixed stream declarations for the AWS Glue connector.

Schemas are module-level and explicit — never introspected from the catalog —
with tz="UTC" on every timestamp field and the default
``overwrite_partition`` write mode keyed on each stream's own window column
so window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "COLUMNS_SCHEMA",
    "COLUMNS_SPEC",
    "DATABASES_SCHEMA",
    "DATABASES_SPEC",
    "PARTITIONS_SCHEMA",
    "PARTITIONS_SPEC",
    "TABLES_SCHEMA",
    "TABLES_SPEC",
]

#: Catalog database definitions from ``GetDatabases``; windowed on
#: ``create_time`` (``Database`` carries no update timestamp at all).
DATABASES_SCHEMA = pa.schema(
    [
        pa.field("name", pa.string()),
        pa.field("description", pa.string()),
        pa.field("location_uri", pa.string()),
        pa.field("parameters", pa.string()),
        pa.field("catalog_id", pa.string()),
        pa.field("create_time", pa.timestamp("us", tz="UTC")),
    ]
)

DATABASES_SPEC = StreamSpec(
    name="databases",
    schema=DATABASES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("create_time",),
)

#: Table definitions from ``GetTables``; windowed on ``update_time`` so
#: schema edits and relocations propagate into recent windows.
TABLES_SCHEMA = pa.schema(
    [
        pa.field("database_name", pa.string()),
        pa.field("name", pa.string()),
        pa.field("description", pa.string()),
        pa.field("owner", pa.string()),
        pa.field("parameters", pa.string()),
        pa.field("table_type", pa.string()),
        pa.field("location", pa.string()),
        pa.field("create_time", pa.timestamp("us", tz="UTC")),
        pa.field("update_time", pa.timestamp("us", tz="UTC")),
        pa.field("last_access_time", pa.timestamp("us", tz="UTC")),
        pa.field("last_analyzed_time", pa.timestamp("us", tz="UTC")),
    ]
)

TABLES_SPEC = StreamSpec(
    name="tables",
    schema=TABLES_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("update_time",),
)

#: Column definitions flattened from the same ``GetTables`` responses as the
#: ``tables`` stream (storage-descriptor columns by ordinal, then partition
#: keys); windowed on the owning table's ``update_time`` — a column change
#: is a table change.
COLUMNS_SCHEMA = pa.schema(
    [
        pa.field("database_name", pa.string()),
        pa.field("table_name", pa.string()),
        pa.field("column_name", pa.string()),
        pa.field("data_type", pa.string()),
        pa.field("comment", pa.string()),
        pa.field("ordinal", pa.int64()),
        pa.field("is_partition_key", pa.bool_()),
        pa.field("update_time", pa.timestamp("us", tz="UTC")),
    ]
)

COLUMNS_SPEC = StreamSpec(
    name="columns",
    schema=COLUMNS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("update_time",),
)

#: Partition rows from ``GetPartitions``; windowed on ``creation_time``.
#: ``partition_values`` is the compact JSON of the API's ``Values`` list.
PARTITIONS_SCHEMA = pa.schema(
    [
        pa.field("database_name", pa.string()),
        pa.field("table_name", pa.string()),
        pa.field("partition_values", pa.string()),
        pa.field("location", pa.string()),
        pa.field("parameters", pa.string()),
        pa.field("creation_time", pa.timestamp("us", tz="UTC")),
        pa.field("last_access_time", pa.timestamp("us", tz="UTC")),
        pa.field("last_analyzed_time", pa.timestamp("us", tz="UTC")),
    ]
)

PARTITIONS_SPEC = StreamSpec(
    name="partitions",
    schema=PARTITIONS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("creation_time",),
)
