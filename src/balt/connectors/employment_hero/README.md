# Employment Hero connector

Extracts fixed-schema, window-bounded streams of Employment Hero HR data
(employee roster and leave requests) into Arrow record batches, so balt
pipelines can load HR data into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads two endpoints from the HR API
(`https://api.employmenthero.com`):

```
GET /api/v1/organisations/{organisation_id}/employees
GET /api/v1/organisations/{organisation_id}/leave_requests
```

Window mapping (bounds come solely from `ExtractWindow`, never the wall
clock; the result is always the exact half-open `[start, end)`):

- **`employees`** windows on `updated_at` — the employee object exposes no
  `created_at`, so `updated_at` is its only time field (a change-window
  stream: an employee edited during extraction can shift pages, which
  de-duplication absorbs, and a later edit moves the record into a later
  window). The request carries `updated_since = start − 1 second`: the docs
  say "changed after this datetime" (exclusive), so the 1-second widening
  guarantees a record exactly at the window start is never lost server-side.
- **`leave_requests`** windows on the immutable `created_at` (RFC 3339).
  The request carries `submitted_from = start.date() − 1 day` and
  `submitted_to = end.date() + 1 day` (`YYYY-MM-DD`, inclusive, timezone
  unstated — hence the ±1-day widening).

Both server-side filters are pre-filters only: every returned record is
re-checked against `start <= t < end` client-side, so the exactness of the
window never depends on the server's bound semantics.

Pagination uses `page_index`/`item_per_page=100` (neither endpoint documents
a sort), fetched sequentially until a page is empty or `page_index` exceeds
the response's `total_pages`; records seen on more than one page are
de-duplicated by `id` (the observation with the later window-time wins), and
rows are sorted by `(time field, id)` before 10,000-row batches are emitted.
The whole window is fetched before the first batch is yielded, so a failed
page can never emit partial results.

## API reference

- API references: https://developer.employmenthero.com/api-references
- Authentication (authorization-code + PKCE, refresh-token grant):
  https://developer.employmenthero.com/api-references/authentication
- Employees list: https://developer.employmenthero.com/api-references/employee/get-employees/v1
- Leave requests list: https://developer.employmenthero.com/api-references/leave-request/get-leave-requests/v1

## Authentication and configuration

Employment Hero does **not** support client-credentials or long-lived
personal tokens — the documented machine-usable path is the OAuth 2.0
**refresh-token grant**. One-time provisioning (out of band, not by the
connector):

1. Create an OAuth application in the Developer Portal
   (https://developer.employmenthero.com/api-references/authentication/obtain-credentials)
   with the scopes your pipelines need, and note its client id/secret.
2. Run the interactive authorization-code + PKCE flow once to obtain a
   refresh token, then store it. Since 2026-09-30 Employment Hero requires
   PKCE, and only PKCE-issued refresh tokens keep working (third-party note:
   https://docs.airbyte.com/integrations/sources/employment-hero).
3. Find the organisation UUID with `GET /v1/organisations`
   (https://developer.employmenthero.com/api-references/organisation/get-organisations/v1).

At the start of each `extract()` the connector POSTs
`https://oauth.employmenthero.com/oauth2/token` with query
`grant_type=refresh_token&refresh_token=…` and form-encoded
`client_id`/`client_secret` (the shape the docs specify), validates the
returned `access_token` (access tokens live 15 minutes; the expiry is never
compared against a clock — one token is fetched per extraction), and sends
`Authorization: Bearer <access_token>` on every data request. The refreshed
refresh token in the response is not persisted: the connector is stateless
and the same refresh token remains usable.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — **no extra dependency, plain `pip install balt-etl`**, and tests
substitute a fake transport instead of the network.

## Environment variables

Environment loading goes through `EmploymentHeroSettings` (a
`pydantic-settings` `BaseSettings` class) whose field descriptions name each
variable, so `EmploymentHeroSettings()` reads them directly. An explicit
constructor argument always wins over the environment, and a missing value
raises an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_EMPLOYMENT_HERO_CLIENT_ID` | OAuth application client id (form data on the token request) | Yes, unless `client_id=` is passed | `client_id` |
| `BALT_EMPLOYMENT_HERO_CLIENT_SECRET` | OAuth application client secret (form data on the token request) | Yes, unless `client_secret=` is passed | `client_secret` |
| `BALT_EMPLOYMENT_HERO_REFRESH_TOKEN` | Long-lived refresh token from the out-of-band PKCE flow | Yes, unless `refresh_token=` is passed | `refresh_token` |
| `BALT_EMPLOYMENT_HERO_ORGANISATION_ID` | Organisation UUID in the endpoint path | Yes, unless `organisation_id=` is passed | `organisation_id` |

## Streams

Both streams are declared in `schemas.py` (never introspected), use
`write_mode="overwrite_partition"` keyed on `partition_by=("event_date",)`,
and derive `event_date` from the stream's window time field.

### `employees`

Window column: `updated_at`. Primary key: `id`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `account_email` | `string` | `account_email` |
| `first_name` | `string` | `first_name` |
| `last_name` | `string` | `last_name` |
| `middle_name` | `string` | nullable |
| `known_as` | `string` | nullable |
| `job_title` | `string` | `job_title` |
| `country` | `string` | `country` |
| `employing_entity` | `string` | `employing_entity` |
| `code` | `string` | `code` |
| `status` | `string` | `status` |
| `employment_type` | `string` | `employment_type` |
| `start_date` | `timestamp[us, tz=UTC]` | `start_date` |
| `termination_date` | `timestamp[us, tz=UTC]` | nullable |
| `updated_at` | `timestamp[us, tz=UTC]` | window column |
| `event_date` | `date32` | derived: UTC date of `updated_at` |

### `leave_requests`

Window column: `created_at`. Primary key: `id`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `string` | `id` |
| `employee_id` | `string` | `employee_id` |
| `employee_name` | `string` | `employee_name` |
| `leave_category_id` | `string` | nullable |
| `leave_category_name` | `string` | `leave_category_name` |
| `status` | `string` | `status` |
| `comment` | `string` | nullable |
| `reason` | `string` | `reason` |
| `unit_type` | `string` | `unit_type` |
| `total_hours` | `float64` | `total_hours` |
| `total_units` | `float64` | `total_units` |
| `processed` | `bool` | `processed` |
| `start_date` | `timestamp[us, tz=UTC]` | leave period start |
| `end_date` | `timestamp[us, tz=UTC]` | leave period end |
| `created_at` | `timestamp[us, tz=UTC]` | window column |
| `updated_at` | `timestamp[us, tz=UTC]` | `updated_at` |
| `edited_at` | `timestamp[us, tz=UTC]` | nullable |
| `processed_at` | `timestamp[us, tz=UTC]` | nullable |
| `event_date` | `date32` | derived: UTC date of `created_at` |

Only declared columns are emitted; undeclared source fields are dropped. A
declared column absent from every record of a fetched page raises naming the
stream and column before any batch is emitted; a column missing from only
some records emits SQL NULL for those rows, and a JSON `null` window time
excludes the record.

## Failures

Errors identify the endpoint and status, carrying the API's
`error`/`errors` body — including HTTP 429 (rate limits are 20 requests per
second / 100 per minute) with its `Retry-After`. The connector never retries
in-process: requests are strictly sequential, pages hold 100 records, and
exactly one token request is made per extraction. A retry belongs to the
orchestrator, which re-runs the same (idempotent) window. Connection
failures raise a chained `ConnectionError` preserving the original failure;
401/403 raises an actionable authentication error (usual causes: a revoked or
rotated refresh token, or missing scopes on the OAuth application).

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.employment_hero import EmploymentHeroConnector

connector = EmploymentHeroConnector()  # credentials from BALT_EMPLOYMENT_HERO_* env vars
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=UTC),
    end=datetime(2026, 1, 2, tzinfo=UTC),
    partition_column="event_date",
)
for batch in connector.extract("employees", window):
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (settings resolution, refresh-token
  exchange, transport seam, window → query, pagination, projection)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/employment-hero/spec.md`; unit tests live in
`tests/test_employment_hero_connector.py`.
