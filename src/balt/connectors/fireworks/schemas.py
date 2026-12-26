"""Fixed stream schemas for the Fireworks billing-usage connector.

Every schema is declared explicitly (never introspected from the API):
timestamps are ``timestamp[us, tz="UTC"]``, ``event_date`` is the UTC calendar
date derived from each bucket's ``startTime`` and is the partition column of
every spec, and all specs keep the default ``overwrite_partition`` write mode.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = [
    "DEDICATED_USAGE_SCHEMA",
    "DEDICATED_USAGE_SPEC",
    "SERVERLESS_USAGE_SCHEMA",
    "SERVERLESS_USAGE_SPEC",
    "TRAINING_USAGE_SCHEMA",
    "TRAINING_USAGE_SPEC",
]

SERVERLESS_USAGE_SCHEMA = pa.schema(
    [
        pa.field("bucket_start", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("model_name", pa.string()),
        pa.field("api_key_id", pa.string()),
        pa.field("prompt_tokens", pa.int64()),
        pa.field("completion_tokens", pa.int64()),
        pa.field("cached_prompt_tokens", pa.int64()),
        pa.field("uncached_prompt_tokens", pa.int64()),
        pa.field("cost_nano_usd", pa.float64()),
    ]
)

SERVERLESS_USAGE_SPEC = StreamSpec(
    name="serverless_usage",
    schema=SERVERLESS_USAGE_SCHEMA,
    partition_by=("event_date",),
)

DEDICATED_USAGE_SCHEMA = pa.schema(
    [
        pa.field("bucket_start", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("deployment_name", pa.string()),
        pa.field("accelerator_type", pa.string()),
        pa.field("base_model", pa.string()),
        pa.field("accelerator_seconds", pa.int64()),
    ]
)

DEDICATED_USAGE_SPEC = StreamSpec(
    name="dedicated_usage",
    schema=DEDICATED_USAGE_SCHEMA,
    partition_by=("event_date",),
)

TRAINING_USAGE_SCHEMA = pa.schema(
    [
        pa.field("bucket_start", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("job_id", pa.string()),
        pa.field("training_session_id", pa.string()),
        pa.field("job_type", pa.string()),
        pa.field("base_model", pa.string()),
        pa.field("usage_type", pa.string()),
        pa.field("tokens", pa.int64()),
        pa.field("accelerator_seconds", pa.int64()),
    ]
)

TRAINING_USAGE_SPEC = StreamSpec(
    name="training_usage",
    schema=TRAINING_USAGE_SCHEMA,
    partition_by=("event_date",),
)
