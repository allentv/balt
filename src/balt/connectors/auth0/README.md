# Auth0 connector

Window-bounded, fixed-schema extraction from the Auth0 Management API:
`users` (identity/profile records) and `logs` (tenant security/audit events)
loaded into Iceberg, Delta, or flat files. No third-party SDK — HTTP uses the
standard library only, so **no extra dependency**: plain `pip install balt-etl`.

## Endpoint and window mapping

| Stream | Endpoint | Window field | Server pre-filter | Client-side check |
| ------ | -------- | ------------ | ----------------- | ----------------- |
| `users` | `GET https://<domain>/api/v2/users` | `created_at` (immutable) | `q=created_at:[<start> TO <end>]`, `sort=created_at:1`, `search_engine=v3` | every record re-tested against `start <= created_at < end` |
| `logs` | `GET https://<domain>/api/v2/logs` | `date` (immutable) | `q=date:[<start> TO <end>]`, `sort=date:1` | every record re-tested against `start <= date < end` |

Bounds come only from `ExtractWindow` (never the wall clock) and are
half-open `[start, end)`: the record at `start` is emitted, the record at
`end` is not. The Lucene range is only a traffic-narrowing pre-filter — its
inclusive bounds are never trusted for membership.

## API reference

- Management API base: <https://auth0.com/docs/api/management/v2>
- List users: <https://auth0.com/docs/api/management/v2/users/get-users>
- Search log events: <https://auth0.com/docs/api/management/v2/logs/get-logs>
- Client-credentials token: <https://auth0.com/docs/get-started/authentication-and-authorization-flow/client-credentials-flow/call-your-api-using-the-client-credentials-flow>
- Rate-limit policy: <https://auth0.com/docs/troubleshoot/customer-support/operational-policies/rate-limit-policy>

## Authentication and configuration

Extraction performs the OAuth2 client-credentials grant once per
`extract()` call:

```
POST https://<domain>/oauth/token
grant_type=client_credentials&client_id=…&client_secret=…&audience=https://<domain>/api/v2/
```

and sends the resulting token as `Authorization: Bearer` on every data
request. The Management API client needs the **`read:users`** and
**`read:logs`** scopes.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `Auth0Settings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`Auth0Settings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_AUTH0_DOMAIN` | Tenant domain, e.g. `acme.auth0.com` (scheme/trailing slash stripped) | Yes, unless `domain=` is passed | `domain` |
| `BALT_AUTH0_CLIENT_ID` | OAuth2 client id for the client-credentials grant | Yes, unless `client_id=` is passed | `client_id` |
| `BALT_AUTH0_CLIENT_SECRET` | OAuth2 client secret for the client-credentials grant | Yes, unless `client_secret=` is passed | `client_secret` |

## Streams

### `users`

Windowed on the immutable `created_at` (offset pagination is stable under
concurrent tenant activity; profile updates are not re-extracted by design —
Auth0 directs sync use cases to Event Streams).

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `user_id` | `string` | `user_id` |
| `email` | `string` | `email` |
| `email_verified` | `bool` | `email_verified` |
| `name` | `string` | `name` |
| `nickname` | `string` | `nickname` |
| `picture` | `string` | `picture` |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` (window field) |
| `updated_at` | `timestamp[us, tz=UTC]` | `updated_at` |
| `logins_count` | `int64` | `logins_count` |
| `event_date` | `date32` | derived: UTC date of `created_at` |

### `logs`

Windowed on the immutable log `date`.

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `log_id` | `string` | `log_id` |
| `date` | `timestamp[us, tz=UTC]` | `date` (window field) |
| `type` | `string` | `type` |
| `description` | `string` | `description` |
| `connection` | `string` | `connection` |
| `client_name` | `string` | `client_name` |
| `user_id` | `string` | `user_id` |
| `ip` | `string` | `ip` |
| `event_date` | `date32` | derived: UTC date of `date` |

Both streams: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. All columns are nullable
(JSON-absent ≡ SQL NULL); a declared column missing from *every* record of a
fetched page raises a drift error before any batch is emitted, and undeclared
source fields are dropped.

## Pagination, the 1,000-result cap, and window splitting

Both endpoints paginate with `page`/`per_page=100` (max 100) and reject
offset pagination past their 1,000-result search cap. The connector stops on
a short page, proactively splits the window at its midpoint before requesting
a page that would push past the cap (and reacts to the server's
"page through the first 1000 records" rejection), then re-queries each
half-open half from page 0 — recursing up to depth 32 before raising an
actionable error rather than truncating. Rows are sorted by
`(time field, id)` and emitted as 10,000-row `pa.RecordBatch` slices, so
reruns over an unchanged tenant are byte-identical.

Rate limits (HTTP 429) surface `x-ratelimit-limit`, `x-ratelimit-remaining`,
and `x-ratelimit-reset` in the raised error; the connector never retries
in-process — the orchestrator re-runs the same (idempotent) window.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.auth0 import Auth0Connector

connector = Auth0Connector()  # or domain=..., client_id=..., client_secret=...
for batch in connector.extract(
    "users",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
):
    print(batch.num_rows)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (settings resolution, token exchange,
  transport seam, window → query, parsing, projection, cap recovery)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_auth0_connector.py`.
