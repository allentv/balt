# Statsig connector

Extracts fixed-schema, window-bounded streams of feature gates, dynamic
configs, and console audit-log entries from the Statsig Console API into
Arrow record batches, so balt pipelines can land flag-as-code inventory and
change history in Iceberg, Delta, or flat files.

## Endpoint and window mapping

Three fixed streams over `https://statsigapi.net` (page-number pagination,
`limit=10`/`page` from 1, stopping when `pagination.nextPage` is null/absent
or a page returns an empty `data` array):

```
GET /console/v1/gates?includeArchived=true&limit=10&page=<n>
GET /console/v1/dynamic_configs?limit=10&page=<n>
GET /console/v1/audit_logs?startDate=<YYYY-MM-DD>&endDate=<YYYY-MM-DD>&limit=10&page=<n>
```

Bounds derive from `window.start`/`window.end` only — never the wall clock —
and stay half-open `[start, end)`:

- **`gates` / `configs`** window on the **effective change time**
  `lastModifiedTime` when set, else `createdTime` (epoch ms). The list
  endpoints document no time-range parameters, so the exact `[start, end)`
  check runs client-side and is authoritative: a record created or edited at
  exactly `start` is kept, at exactly `end` dropped; a never-modified object
  falls back to its creation time; a record with no parseable effective time
  is excluded (SQL NULL semantics).
- **`audit_logs`** requests carry day-granular `startDate`/`endDate` — the
  UTC dates of `window.start`/`window.end`, always sent (omitting them would
  substitute the API's wall-clock-relative "last 90 days" default). Those
  server bounds are inclusive and only narrow traffic: each entry's
  `event_time` is reconstructed from the entry's `date` + `time`, **parsed
  as UTC** (the recorded design assumption — every other Statsig timestamp
  is epoch ms/UTC), and re-checked against the exact `[start, end)` interval
  client-side. An entry whose `date`/`time` is missing or unparsable is
  excluded.

Ordering is deterministic — `id` for `gates`/`configs`, `(event_time, id)`
for `audit_logs` — and JSON columns serialize canonically (sorted keys,
compact separators), so reruns of an unchanged window emit identical
batches.

## API reference

- [Console API introduction (base URL, `STATSIG-API-KEY`, `STATSIG-API-VERSION`)](https://docs.statsig.com/console-api/introduction)
- [`GET /console/v1/gates`](https://docs.statsig.com/api-reference/gates/list-gates)
- [`GET /console/v1/dynamic_configs`](https://docs.statsig.com/api-reference/dynamic-configs/list-dynamic-configs)
- [`GET /console/v1/audit_logs`](https://docs.statsig.com/api-reference/audit-logs/list-audit-logs)
- [API keys (Console vs client/server keys)](https://docs.statsig.com/access-management/api-keys)

## Authentication and configuration

Every request carries `STATSIG-API-KEY` with a **Console API key** created in
Project Settings → Environments & Keys, plus `STATSIG-API-VERSION: 20240601`.
Only a Console API key can call this API — client and server (secret) keys
cannot — and a personal Console key is scoped to its creator's role, so a
missing scope surfaces as HTTP 403.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency (`pip install balt-etl` is enough; there is no
`balt-etl[statsig]` extra), and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `StatsigSettings` (a `pydantic-settings`
`BaseSettings` class) whose field description names the variable, so
`StatsigSettings()` reads it directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable            | Purpose                                        | Required                       | Constructor override |
| ------------------- | ---------------------------------------------- | ------------------------------ | -------------------- |
| `BALT_STATSIG_API_KEY` | Statsig **Console** API key sent as `STATSIG-API-KEY` | Yes, unless `api_key=` is passed | `api_key`          |

## Streams

Fixed schemas (never introspected); responses are projected to exactly these
fields and undeclared source fields (`permalink`, `targetApps`,
`holdoutIDs`, `checksPerHour`, …) are dropped. A declared column absent from
every record of a fetched page raises before any batch is emitted; columns
absent/null on individual records emit NULL.

### `gates`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` (primary key) | `id` |
| `name` | `string` (nullable) | `name` |
| `id_type` | `string` (nullable) | `idType` |
| `tags` | `string` (canonical JSON) | `tags` |
| `rules` | `string` (canonical JSON) | `rules` |
| `creator_id` | `string` (nullable) | `creatorID` |
| `creator_name` | `string` (nullable) | `creatorName` |
| `last_modifier_id` | `string` (nullable) | `lastModifierID` |
| `last_modifier_name` | `string` (nullable) | `lastModifierName` |
| `version` | `int64` (nullable) | `version` |
| `created_time` | `timestamp[us, tz=UTC]` (nullable) | `createdTime` (epoch ms) |
| `last_modified_time` | `timestamp[us, tz=UTC]` (nullable) | `lastModifiedTime` (epoch ms; window falls back to `createdTime` when null) |
| `event_date` | `date32` | derived: UTC date of the effective change time |

### `configs`

The `gates` columns plus:

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `default_value` | `string` (canonical JSON) | `defaultValue` |

(`includeArchived` is sent only on `gates` — the parameter is undocumented
on `dynamic_configs`; archivals there remain visible in `audit_logs`.)

### `audit_logs`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` (primary key) | `id` |
| `name` | `string` (nullable) | `name` |
| `change_log` | `string` (nullable) | `changeLog` |
| `action_type` | `string` (nullable) | `actionType` |
| `updated_by` | `string` (nullable) | `updatedBy` |
| `updated_by_user_id` | `string` (nullable) | `updatedByUserID` |
| `modifier_email` | `string` (nullable) | `modifierEmail` |
| `changes` | `string` (canonical JSON) | `changes` |
| `tags` | `string` (canonical JSON) | `tags` |
| `target_app_ids` | `string` (canonical JSON) | `targetAppIDs` |
| `event_time` | `timestamp[us, tz=UTC]` | derived: `date` + `time`, parsed as UTC |
| `event_date` | `date32` | derived: UTC date of `event_time` |

Load shape for all three streams: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

Failure posture: non-2xx responses raise with the HTTP status and the API's
`message` (401 explains the Console-API-key requirement, 403 the missing
role scope); **429 raises with no automatic retry** — pages are requested
with a conservative `limit=10` and the orchestrator owns backoff, because
rejected attempts still count against Statsig's quota. Connection failures
raise a chained `ConnectionError`; wrong-shape bodies raise naming the
endpoint; a failed page emits zero batches.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.statsig import StatsigConnector

connector = StatsigConnector()  # or api_key=... (wins over BALT_STATSIG_API_KEY)
batches = connector.extract(
    "gates",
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
  window → query parameters, pagination, boundary filter, projection,
  ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_statsig_connector.py`.
