# Fireworks connector

Extracts fixed-schema, window-bounded billing-usage streams from the Fireworks
AI Gateway API into Arrow record batches, so balt pipelines can load usage and
cost data into Iceberg, Delta, or flat files.

## Endpoint and window mapping

All three streams come from a single endpoint:

```
GET https://api.fireworks.ai/v1/accounts/{account_id}/billingUsage
```

- `startTime` is inclusive and `endTime` is exclusive — a direct match for the
  half-open `ExtractWindow` `[start, end)`; bounds come solely from the window
  argument, never from the wall clock.
- The API rejects `endTime - startTime` greater than **31 days**. Windows
  longer than the cap are tiled into consecutive ≤31-day sub-windows that
  jointly cover `[start, end)` without overlap; requests run sequentially and
  rows concatenate into one deterministic stream.
- Each parsed bucket is additionally filtered client-side:
  `start <= bucket.startTime < end`.
- The `usageType` parameter selects each stream's slice and an explicit
  `groupBy` fixes row granularity per stream (independent of account defaults).

## API reference

The official [Fireworks API reference](https://docs.fireworks.ai/api-reference/introduction)
documents the gateway API; each endpoint page embeds the underlying OpenAPI
3.1 block (parameters, enums, and response schemas) that this connector's
endpoint and stream definitions were pinned against.

## Authentication

Auth is `Authorization: Bearer <api key>`. Credentials are resolved per
extraction through the `pydantic-settings` class `FireworksSettings`:
constructor arguments override the environment, and a missing value raises an
error naming the environment variable. No credential is ever hardcoded.

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_FIREWORKS_API_KEY` | Fireworks API key used as the Bearer token | Yes, unless passed to the constructor | `FireworksConnector(api_key=...)` |
| `BALT_FIREWORKS_ACCOUNT_ID` | Account id placed in the endpoint path | Yes, unless passed to the constructor | `FireworksConnector(account_id=...)` |

## Streams

Each stream declares a fixed `pa.Schema` (all timestamps are
`timestamp[us, tz="UTC"]`), derives `event_date` (the UTC date of the bucket
start) as its partition column, and uses the default `overwrite_partition`
write mode.

### `serverless_usage` — `usageType=SERVERLESS`, `groupBy=model_name,api_key_id`

| Column | Type | Source |
| --- | --- | --- |
| `bucket_start` | timestamp[us, UTC] | `startTime` |
| `event_date` | date32 | derived (UTC date of `bucket_start`) |
| `model_name` | string | `group["model_name"]` (missing → NULL) |
| `api_key_id` | string | `group["api_key_id"]` (missing → NULL) |
| `prompt_tokens` | int64 | `promptTokens` (proto int64 string) |
| `completion_tokens` | int64 | `completionTokens` (proto int64 string) |
| `cached_prompt_tokens` | int64 | `cachedPromptTokens` (proto int64 string) |
| `uncached_prompt_tokens` | int64 | `uncachedPromptTokens` (proto int64 string) |
| `cost_nano_usd` | float64 | `costNanoUsd` |

### `dedicated_usage` — `usageType=DEDICATED_DEPLOYMENT`, `groupBy=deployment_name,accelerator_type`

| Column | Type | Source |
| --- | --- | --- |
| `bucket_start` | timestamp[us, UTC] | `startTime` |
| `event_date` | date32 | derived (UTC date of `bucket_start`) |
| `deployment_name` | string | `group["deployment_name"]` (missing → NULL) |
| `accelerator_type` | string | `group["accelerator_type"]` (missing → NULL) |
| `base_model` | string | `baseModel` |
| `accelerator_seconds` | int64 | `acceleratorSeconds` (proto int64 string) |

### `training_usage` — `usageType=TRAINING`, `groupBy=job_id,training_session_id,job_type,base_model`

| Column | Type | Source |
| --- | --- | --- |
| `bucket_start` | timestamp[us, UTC] | `startTime` |
| `event_date` | date32 | derived (UTC date of `bucket_start`) |
| `job_id` | string | `group["job_id"]` (missing → NULL) |
| `training_session_id` | string | `group["training_session_id"]` (missing → NULL) |
| `job_type` | string | `group["job_type"]` (missing → NULL) |
| `base_model` | string | `group["base_model"]` (missing → NULL) |
| `usage_type` | string | `usageType` |
| `tokens` | int64 | `tokens` (proto int64 string) |
| `accelerator_seconds` | int64 | `acceleratorSeconds` (proto int64 string) |

Undeclared response fields are dropped; a declared field missing from a
successful response raises before any batch is emitted. Rows are ordered by
`(bucket_start, group-by columns)` and emitted in 10,000-row batches.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.fireworks import FireworksConnector

connector = FireworksConnector()  # reads BALT_FIREWORKS_API_KEY/BALT_FIREWORKS_ACCOUNT_ID
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=timezone.utc),
    end=datetime(2026, 2, 15, tzinfo=timezone.utc),  # 45 days: tiled into ≤31-day requests
)
for batch in connector.extract("serverless_usage", window):
    ...  # pa.RecordBatch matching the stream's declared schema
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` and `StreamSpec` per stream
- `connector.py` — implementation (config resolution, transport seam, 31-day
  tiling, window mapping, projection, ordering, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_fireworks_connector.py`.
