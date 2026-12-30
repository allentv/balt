# Mixpanel connector

Extracts raw Mixpanel product-analytics events as one fixed-schema
`events` stream, straight from Mixpanel's Raw Event Export API — the system
of record for product behavior — so balt pipelines can load them into
Iceberg, Delta, or flat files with idempotent, window-bounded reruns.

## Endpoint and window mapping

`GET {host}/api/2.0/export?from_date=YYYY-MM-DD&to_date=YYYY-MM-DD&time_in_ms=true&project_id=<id>`

- `from_date`/`to_date` are **inclusive** `yyyy-mm-dd` day bounds derived
  solely from `ExtractWindow`: `from_date` is the UTC calendar date of
  `window.start`, `to_date` the UTC calendar date of `window.end` (the
  boundary days are over-fetched). Wall-clock time is never consulted.
- `time_in_ms=true` makes `properties.time` exact milliseconds since the
  epoch (the default is seconds).
- The response is JSONL — one raw event object per line.
- Every event is then re-checked client-side against the exact half-open
  `[start, end)` interval on its `time` (converted to tz-aware UTC), so only
  events inside the window are emitted regardless of day-range inclusivity.
- Caveat: for projects created before 2023-01-01 Mixpanel interprets
  `from_date`/`to_date` in the current project time zone instead of UTC;
  only the coarseness of the fetched day range is affected — the millisecond
  client-side filter keeps selection UTC-scoped either way.
- No `limit` parameter is sent: `limit` caps at 100,000 events and would
  silently truncate; the full range streams back as one JSONL response.
- Raw exports are not deduplicated. Rows are emitted in a deterministic
  order (`time`, `insert_id`, `event`, `distinct_id`), so reruns of an
  unchanged window are byte-identical; reconcile genuinely re-ingested
  events downstream via `insert_id`.

## API reference

- [Raw Event Export reference](https://developer.mixpanel.com/reference/raw-event-export)

## Authentication and configuration

Requests use HTTP Basic auth with a **project service account**'s username
and secret (created in Mixpanel admin; the secret is shown once) and always
carry `project_id` as a query parameter, which service-account requests
require. Credentials come from constructor arguments or environment
variables — never hardcoded. HTTP uses the standard library (`urllib`)
behind an injectable `transport=` seam — no extra dependency, and tests
substitute a fake transport instead of the network.

## Environment variables

Environment loading goes through `MixpanelSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`MixpanelSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_MIXPANEL_USERNAME` | Project service account username (HTTP Basic user) | Yes, unless `username=` is passed | `username` |
| `BALT_MIXPANEL_SECRET` | Project service account secret (HTTP Basic password) | Yes, unless `secret=` is passed | `secret` |
| `BALT_MIXPANEL_PROJECT_ID` | Project id sent as the `project_id` query parameter | Yes, unless `project_id=` is passed | `project_id` |
| `BALT_MIXPANEL_HOST` | Data-residency host: `https://data.mixpanel.com` (US), `https://data-eu.mixpanel.com` (EU), `https://data-in.mixpanel.com` (India) | No (defaults to `https://data.mixpanel.com`) | `host` |

Calling the wrong regional host errors or returns no data — set
`BALT_MIXPANEL_HOST` to match the project's data residency.

## Streams

### `events`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `event` | `string` | top-level `event` (event name) |
| `time` | `timestamp[us, tz=UTC]` | `properties.time` (ms epoch, `time_in_ms=true`) |
| `distinct_id` | `string` | `properties.distinct_id` |
| `insert_id` | `string` | `properties.$insert_id` |
| `session_id` | `string` (nullable) | `properties.$session_id` (optional; absent → NULL) |
| `properties` | `string` | raw properties bag as compact JSON with sorted keys |
| `event_date` | `date32` | derived: UTC date of `time` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Undeclared properties (including
all other `$`-specials) never widen the schema; a declared field missing
from an exported event raises before any batch is emitted.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.mixpanel import MixpanelConnector

connector = MixpanelConnector()  # reads BALT_MIXPANEL_* environment variables
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → day range, JSONL parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_mixpanel_connector.py`.
