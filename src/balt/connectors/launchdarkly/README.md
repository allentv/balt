# LaunchDarkly connector

Window-bounded extraction from the [LaunchDarkly REST
API](https://launchdarkly.com/docs/guides/api/rest-api) into fixed-schema Arrow
streams: feature-flag inventory (`flags`), environment configuration correlated
with the audit log (`environments`), and the change record (`audit_events`).
Teams use it to load flag and audit history into Iceberg, Delta, or flat files
under the same projection, window, and idempotency obligations as every other
balt source.

**No extra install** — plain `pip install balt-etl`. HTTP uses only the
standard library (`urllib`) behind an injectable `transport=` seam, so tests
never touch the network.

## Endpoint and window mapping

| Stream | Endpoint | Window field | Server-side narrowing | Client-side check |
| ------- | ------- | ------- | ------- | ------- |
| `flags` | `GET /api/v2/flags/{projectKey}` | `creationDate` (epoch ms) | none (full list, paged) | exact half-open `[start, end)` on `creationDate` |
| `audit_events` | `GET /api/v2/auditlog` | entry `date` (epoch ms) | `after`/`before` epoch-ms bounds from the window | exact half-open `[start, end)` on `date` |
| `environments` | `GET /api/v2/auditlog?spec=proj/<key>:env/*` + `GET /api/v2/projects/{projectKey}/environments` | audit-correlated `changed_at` | same `after`/`before` bounds + resource specifier | exact half-open `[start, end)` on `changed_at` |

Bounds derive only from `ExtractWindow` — never the wall clock. Audit requests
send **`after = start − 1` ms** so an entry at exactly `window.start` stays
reachable at millisecond precision (the server bound is read as exclusive; if
it is inclusive instead, the extra earlier entry is dropped by the
authoritative client-side check), and `before = end`. The client-side
half-open re-check always wins over the server's boundary semantics; a record
with a missing or unparsable window time is excluded (SQL NULL semantics).

Because environment objects carry no timestamp field of their own, the
`environments` stream is audit-correlated: an environment is emitted only when
its own resource has at least one audit event in the window (an entry marks an
environment when one of its `target.resources` specifiers has `env/<key>` as
its terminal segment — `proj/P:env/E:flag/F` is a flag change and marks
nothing), and `changed_at` is the latest such in-window event time.
Environment SDK keys (`apiKey`, `mobileKey`) are never projected: only the
declared columns below ever leave the API response path.

## API reference

- [List feature flags](https://launchdarkly.com/docs/api/feature-flags/list-feature-flags)
- [List audit log entries](https://launchdarkly.com/docs/api/audit-log/list-audit-log-entries)
- [List environments](https://launchdarkly.com/docs/api/environments/list-environments)
- [REST API guide](https://launchdarkly.com/docs/guides/api/rest-api) (auth,
  versioning)

## Authentication and configuration

Every request sends the access token **verbatim** in the `Authorization`
header (no `Bearer` prefix, per the LaunchDarkly docs) and an explicit
`LD-API-Version: 20240415` header. SDK/mobile/client-side keys cannot access
the REST API — use a personal or service token with read scope on the project.

Environment loading goes through `LaunchDarklySettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`LaunchDarklySettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_LAUNCHDARKLY_API_TOKEN` | Access token sent in the `Authorization` header | Yes, unless `api_token=` is passed | `api_token` |
| `BALT_LAUNCHDARKLY_PROJECT_KEY` | Project key addressing `/api/v2/flags/{projectKey}` | Yes, unless `project_key=` is passed | `project_key` |

## Streams

All three streams are `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)` (`event_date` is the derived UTC date of the
stream's window field), so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. JSON-valued columns serialize
canonically (`sort_keys=True`, compact separators) and rows sort
deterministically (`key` for `flags`/`environments`, `(date, id)` for
`audit_events`), so reruns over an unchanged account are byte-identical.

### `flags`

Window: `creationDate` → `creation_date`. Paged with `limit=100`/`offset`
until `items` is empty or `offset` reaches `totalCount`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `key` | `string` | `key` (primary key) |
| `name` | `string` | `name` |
| `description` | `string` | `description` |
| `kind` | `string` | `kind` |
| `creation_date` | `timestamp[us, tz=UTC]` | `creationDate` (epoch ms, window column) |
| `tags` | `string` | `tags` (canonical JSON) |
| `variations` | `string` | `variations` (canonical JSON) |
| `defaults` | `string` | `defaults` (canonical JSON) |
| `environments` | `string` | `environments` (canonical JSON) |
| `event_date` | `date32` | derived: UTC date of `creation_date` |

### `environments`

Window: audit-correlated `changed_at`. The audit fetch narrows server-side
with `spec=proj/<projectKey>:env/*`; the environments collection is followed
through `_links.next`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `key` | `string` | `key` (primary key) |
| `name` | `string` | `name` |
| `changed_at` | `timestamp[us, tz=UTC]` | latest in-window audit event for `env/<key>` (window column) |
| `color` | `string` | `color` |
| `default_ttl` | `int64` | `defaultTtl` |
| `secure_mode` | `bool` | `secureMode` |
| `default_track_events` | `bool` | `defaultTrackEvents` |
| `require_comments` | `bool` | `requireComments` |
| `confirm_changes` | `bool` | `confirmChanges` |
| `critical` | `bool` | `critical` |
| `tags` | `string` | `tags` (canonical JSON) |
| `event_date` | `date32` | derived: UTC date of `changed_at` |

`apiKey` and `mobileKey` exist in the response but are deliberately **not**
declared: SDK keys are credentials and must not land in a lakehouse.

### `audit_events`

Window: entry `date` (epoch ms, tolerant of the numeric-string form). Paged
with `limit=20` (the endpoint maximum) through `_links.next`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `_id` (primary key) |
| `date` | `timestamp[us, tz=UTC]` | `date` (epoch ms, window column) |
| `kind` | `string` | `kind` |
| `name` | `string` | `name` |
| `description` | `string` | `description` |
| `short_description` | `string` | `shortDescription` |
| `comment` | `string` | `comment` (NULL when absent) |
| `title` | `string` | `title` (NULL when absent) |
| `title_verb` | `string` | `titleVerb` (NULL when absent) |
| `member_id` | `string` | `member._id` (NULL when absent) |
| `member_email` | `string` | `member.email` (NULL when absent) |
| `token_id` | `string` | `token._id` (NULL when absent) |
| `token_name` | `string` | `token.name` (NULL when absent) |
| `target_name` | `string` | `target.name` (NULL when absent) |
| `target_resources` | `string` | `target.resources` (canonical JSON) |
| `accesses` | `string` | `accesses` (canonical JSON) |
| `event_date` | `date32` | derived: UTC date of `date` |

## Failure and rate-limit posture

HTTP 401/403 raises an error including the API's `{code, message}` body and
the likely causes (invalid/revoked token, missing read scope). HTTP 429 raises
an error including the `rate_limited` message with **no in-process retry** —
the audit endpoint allows 20 entries per request, so dense windows page
sequentially; the orchestrator owns backoff and re-runs the same window, which
stays idempotent. Connection failures raise a chained `ConnectionError`
preserving the original; malformed or wrong-shape JSON raises naming the
endpoint. The whole window is buffered before the first batch, so a failed
page emits zero batches.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.launchdarkly import LaunchDarklyConnector

connector = LaunchDarklyConnector()  # reads BALT_LAUNCHDARKLY_* from the env
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
    partition_column="event_date",
)
for batch in connector.extract("audit_events", window):
    print(batch.num_rows)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → query, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_launchdarkly_connector.py`; the contract-gate
factory lives in `tests/contract_cases/launchdarkly.py`.
