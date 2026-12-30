# Okta connector

Window-bounded extraction from the Okta REST API: the org's workforce
identities (`users`) and its System Log audit trail (`logs`), projected onto
fixed schemas so balt pipelines can load identity and audit data into Iceberg,
Delta, or flat files. Pure stdlib HTTP — no third-party SDK, no extra to
install (`pip install balt-etl` is enough).

## Endpoint and window mapping

| Stream | Endpoint | Server-side pre-filter (widened 1s each side) | Client-side check |
| ------ | -------- | --------------------------------------------- | ----------------- |
| `users` | `GET /api/v1/users` | `search=created ge "<start−1s>" and created lt "<end+1s>"` (URL-encoded, millisecond literals), `limit=200` | exact half-open `[start, end)` on `created` |
| `logs` | `GET /api/v1/logs` | `since=<start−1s>&until=<end+1s>&sortOrder=ASCENDING&limit=1000` (bounded System Log query) | exact half-open `[start, end)` on `published` |

Bounds derive from `window.start`/`window.end` only (never the wall clock).
The pre-filter only narrows traffic: every returned record is re-checked
client-side with `start <= t < end`, so the record at the start is emitted and
the record at the end is not. A null window time excludes the record.

## API reference

- Core Okta API (auth, pagination, rate limits): <https://developer.okta.com/docs/reference/core-okta-api/>
- List users: <https://developer.okta.com/docs/api/openapi/okta-management/management/tags/user/other/listusers>
- System Log query: <https://developer.okta.com/docs/reference/system-log-query/>
- Rate limits (`E0000047`): <https://developer.okta.com/docs/reference/rate-limits/>

## Authentication and configuration

Every request carries `Authorization: SSWS <token>` with the org's API token.
HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network. The connector is strictly read-only and needs an API token
issued from a least-privilege service account with the `okta.users.read` and
`okta.logs.read` admin grants.

## Environment variables

Environment loading goes through `OktaSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`OktaSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_OKTA_ORG_URL` | Okta org URL (with/without scheme, trailing slash tolerated) | Yes, unless `org_url=` is passed | `org_url` |
| `BALT_OKTA_API_TOKEN` | API token sent as `Authorization: SSWS <token>` | Yes, unless `api_token=` is passed | `api_token` |

## Streams

### `users`

Window field: `created` (immutable, server-set). Sorted by `(created, id)`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` (primary key) |
| `status` | `string` | `status` |
| `created` | `timestamp[us, tz=UTC]` | window column |
| `activated` | `timestamp[us, tz=UTC]` | `activated` |
| `statusChanged` | `timestamp[us, tz=UTC]` | `statusChanged` |
| `lastUpdated` | `timestamp[us, tz=UTC]` | `lastUpdated` |
| `login` | `string` | `profile.login` |
| `email` | `string` | `profile.email` |
| `firstName` | `string` | `profile.firstName` |
| `lastName` | `string` | `profile.lastName` |
| `event_date` | `date32` | derived: UTC date of `created` |

### `logs`

Window field: `published` (the System Log's own ordering key). Sorted by
`(published, uuid)`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `uuid` | `string` | `uuid` (primary key) |
| `published` | `timestamp[us, tz=UTC]` | window column |
| `eventType` | `string` | `eventType` |
| `displayMessage` | `string` | `displayMessage` |
| `severity` | `string` | `severity` |
| `outcome_result` | `string` | `outcome.result` |
| `actor_id` | `string` | `actor.id` |
| `actor_type` | `string` | `actor.type` |
| `actor_alternate_id` | `string` | `actor.alternateId` |
| `actor_display_name` | `string` | `actor.displayName` |
| `client_ip` | `string` | `client.ipAddress` |
| `event_date` | `date32` | derived: UTC date of `published` |

Both streams use `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Undeclared payload baggage
(`credentials`, `links`, `target[]`, `debugContext`, …) is dropped; a
declared column absent from every record of a fetched page raises before any
batch is emitted (JSON-absent on some records is SQL NULL).

## Pagination and failures

Both endpoints paginate with cursor links: the connector follows each
response's `Link: rel="next"` value verbatim (never rebuilding cursor URLs)
and stops when a response carries no next link — no result cap, no window
splitting. The whole window is fetched before the first batch is yielded, so
a failed page can never emit partial results. Failures are translated into
actionable errors with no in-process retry: 401/403 name the endpoint,
status, and required read scope; 429 surfaces `X-Rate-Limit-Limit`,
`X-Rate-Limit-Remaining`, `X-Rate-Limit-Reset`, and `E0000047`;
connection failures raise a chained `ConnectionError`. Re-running the same
window stays idempotent.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.okta import OktaConnector

connector = OktaConnector()  # or org_url=..., api_token=...
batches = connector.extract(
    "users",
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
  window → query, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_okta_connector.py`.
