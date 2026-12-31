"""Fixed stream declarations for the dbt connector.

dbt's artifacts have a fixed, versioned JSON structure, so the schemas are
declared here as schema-as-code — never inferred from a payload. Every
timestamp field uses ``tz="UTC"``, each stream derives ``event_date`` (the
UTC date of its window field) so writers can partition on it, and columns
dbt always populates are ``nullable=False`` so a NULL surfaces as a drift
error instead of silent corruption (the AGENTS.md schema rules).
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["MODELS_SCHEMA", "MODELS_SPEC", "RUNS_SCHEMA", "RUNS_SPEC"]

#: One row per ``results[]`` entry of a ``run_results.json`` artifact:
#: node-execution fields plus the artifact's ``dbt_version``/``generated_at``
#: and the derived ``event_date`` partition column.
RUNS_SCHEMA = pa.schema(
    [
        pa.field("invocation_id", pa.string(), nullable=False),
        pa.field("unique_id", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("thread_id", pa.string(), nullable=False),
        pa.field("execution_time", pa.float64(), nullable=False),
        pa.field("started_at", pa.timestamp("us", tz="UTC")),
        pa.field("completed_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("message", pa.string()),
        pa.field("failures", pa.int64()),
        pa.field("compiled", pa.bool_()),
        pa.field("relation_name", pa.string()),
        pa.field("dbt_version", pa.string(), nullable=False),
        pa.field("generated_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("event_date", pa.date32(), nullable=False),
    ]
)

#: The ``runs`` stream: windowed half-open on ``completed_at`` (the last
#: timing step's completion time), partitioned by the derived ``event_date``.
RUNS_SPEC = StreamSpec(
    name="runs",
    schema=RUNS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("invocation_id", "unique_id"),
    partition_by=("event_date",),
)

#: One row per ``resource_type == "model"`` node of a ``manifest.json``
#: artifact: the node's identity/location fields, its configured
#: materialization, the epoch-seconds ``created_at`` as a UTC timestamp, and
#: the artifact's ``generated_at`` plus the derived ``event_date``.
MODELS_SCHEMA = pa.schema(
    [
        pa.field("unique_id", pa.string(), nullable=False),
        pa.field("name", pa.string(), nullable=False),
        pa.field("package_name", pa.string(), nullable=False),
        pa.field("database", pa.string()),
        pa.field("schema", pa.string(), nullable=False),
        pa.field("alias", pa.string(), nullable=False),
        pa.field("path", pa.string(), nullable=False),
        pa.field("original_file_path", pa.string(), nullable=False),
        pa.field("materialized", pa.string(), nullable=False),
        pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("generated_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("event_date", pa.date32(), nullable=False),
    ]
)

#: The ``models`` stream: windowed on the manifest's
#: ``metadata.generated_at`` (whole manifest generations, all-in or all-out),
#: partitioned by the derived ``event_date``.
MODELS_SPEC = StreamSpec(
    name="models",
    schema=MODELS_SCHEMA,
    write_mode="overwrite_partition",
    primary_key=("unique_id", "generated_at"),
    partition_by=("event_date",),
)
