# Amplitude connector

Extracts raw Amplitude product-analytics events as one fixed-schema `events`
stream from Amplitude's **Export API** — the only programmatic path out of
Amplitude. The connector handles the hour-slice window mapping, ZIP/gzip
JSONL decoding, exact half-open trimming, projection, and deterministic
ordering that pipeline authors otherwise re-derive per pipeline.

## Endpoint and window mapping

- Endpoint: `GET {host}/api/2/export?start=YYYYMMDDTHH&end=YYYYMMDDTHH`
  against `BALT_AMPLITUDE_HOST` (default `https://amplitude.com`).
- The API's `start`/`end` are **inclusive** UTC hour stamps and the range is
  selected by **`server_upload_time`** (when the event was uploaded), not
  `event_time` (when it happened).
- `ExtractWindow` maps to consecutive inclusive hour slices derived solely
  from `window.start`/`window.end` — start floored to the hour, end ceiled
  to the hour — one request per hour, never wall clock. Each event is then
  re-checked client-side against the exact half-open `[start, end)` interval
  on `server_upload_time`, so events outside the window inside a boundary
  hour are dropped before any batch is emitted.
- **`event_time` may lie outside the window**: the API cannot slice by event
  time, so late-uploaded events are guaranteed retrievable by upload-time
  windows while event-time slicing would silently miss them. Consumers slice
  on `event_time` downstream if needed.
- **~2-hour export delay**: data becomes available roughly two hours after
  upload; a very recent hour can return 404 although events exist (treated
  as empty — a later rerun of the same window finds it).
- **HTTP 404 = empty hour**: no export files exist for that slice yet; the
  extract continues, and a window made only of 404 hours completes with zero
  batches.
- **365-day span limit**: the API accepts at most 365 days per request; the
  connector validates the window span and raises with an actionable error
  before any request.

## API reference

- [Amplitude Export API](https://amplitude.com/docs/apis/analytics/export)
- [Amplitude authentication (Basic auth for the Export API)](https://amplitude.com/docs/apis/authentication)

## Authentication and configuration

Requests use HTTP Basic auth with the project **API key as username** and
the **secret key as password** (`Authorization: Basic base64(api_key:secret_key)`).
Credentials are never hardcoded and never logged. HTTP uses the standard
library (`urllib`) behind an injectable `transport=` seam — no extra
dependency — and tests substitute a fake transport instead of the network.

## Environment variables

Environment loading goes through `AmplitudeSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`AmplitudeSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing required value raises an
error naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_AMPLITUDE_API_KEY` | Project API key (Basic auth username) | Yes, unless `api_key=` is passed | `api_key` |
| `BALT_AMPLITUDE_SECRET_KEY` | Project secret key (Basic auth password) | Yes, unless `secret_key=` is passed | `secret_key` |
| `BALT_AMPLITUDE_HOST` | API host; EU-residency projects set `https://analytics.eu.amplitude.com` | No (default `https://amplitude.com`) | `host` |

## Streams

### `events`

One row per exported event, projected onto the declared schema — undeclared
source keys never widen it, and a documented-always-present field missing
from an event raises before any batch is emitted. `event_properties` and
`user_properties` render as compact JSON with sorted keys (byte-stable
across runs).

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `event_time` | `timestamp[us, tz=UTC]` | `event_time` (may fall outside the window) |
| `server_upload_time` | `timestamp[us, tz=UTC]` | `server_upload_time` (window key) |
| `event_name` | `string` | `event_type` |
| `user_id` | `string` (nullable) | `user_id` (absent → NULL) |
| `device_id` | `string` (nullable) | `device_id` (absent → NULL) |
| `uuid` | `string` (nullable) | `uuid` (absent → NULL) |
| `session_id` | `int64` (nullable) | `session_id` (`-1` → NULL) |
| `platform` | `string` | `platform` |
| `event_properties` | `string` | `event_properties` (canonical compact JSON) |
| `user_properties` | `string` | `user_properties` (canonical compact JSON) |
| `insert_id` | `string` | `$insert_id` |
| `event_date` | `date32` | derived: UTC date of `server_upload_time` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Rows are emitted in a
deterministic total order — `server_upload_time`, then `event_time`,
`event_name`, `insert_id`, `uuid` — so reruns of an unchanged window are
identical. Note the Export API is not deduplicated; `insert_id`/`uuid` are
carried for downstream reconciliation.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.amplitude import AmplitudeConnector

# Credentials come from BALT_AMPLITUDE_API_KEY / BALT_AMPLITUDE_SECRET_KEY
# (BALT_AMPLITUDE_HOST is optional, default https://amplitude.com).
connector = AmplitudeConnector()
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, 0, tzinfo=timezone.utc),
        end=datetime(2026, 1, 1, 6, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

Prefer day-scale windows: one request per hour slice means a 365-day window
is up to 8,760 requests against a limit of 360 requests/hour (HTTP 429 is
raised, never retried in place — the orchestrator retries the window
idempotently).

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → hour slices, ZIP/gzip/JSONL decoding, projection, ordering)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_amplitude_connector.py`.
