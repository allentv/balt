# Navan connector

Extracts fixed-schema, window-bounded streams from the Navan Expense API
(generic transactions + accounting-settings audit logs) into Arrow record
batches, so balt pipelines can load corporate travel-and-expense activity
into Iceberg, Delta, or flat files.

HTTP uses only the standard library (`urllib`) behind an injectable
`transport=` seam — **no extra dependency**; plain `pip install balt-etl`
is all this connector needs.

## Endpoint and window mapping

Base URL: `https://api.navan.com/v1/expense`.

### `transactions` — `GET /transactions`

```
GET /transactions
    ?type=TRANSACTIONS,MANUAL_TRANSACTIONS,CONNECT,REPAYMENTS,FEES,
          ADJUSTMENTS,DAILY_REBATE,DISPUTE,STATEMENT_PAYMENTS
    &transaction_date.from=<window dates - 1 day>
    &transaction_date.to=<(window end - 1µs).date() + 1 day>
    &cursor=<next_cursor>
```

Bounds come solely from the `ExtractWindow`. Because the API's
`.from`/`.to` inclusiveness is undocumented, each request pads one day on
each side, and **every returned record is re-checked client-side** against
the exact half-open `[start, end)` interval — the pre-filter only narrows
traffic, it never decides membership. `transaction_date` is day-grained
(`YYYY-MM-DD`, emitted as `date32`): a record's window instant is its UTC
midnight, so any half-open window contains **all or none** of a day's
records. Windows wider than 90 days are split into deterministic,
disjoint sub-windows (with the ±1-day padding the server-side span stays
within the API's documented 93-day date-range cap), so every record is
emitted exactly once.

### `audit_logs` — `GET /audit-logs`

```
GET /audit-logs?from=<window start RFC-3339>&to=<window end RFC-3339>
    &size=500&cursor=<next_cursor>
```

The bounds are sent verbatim (documented inclusive `from` / exclusive
`to` — exactly `ExtractWindow` semantics) and re-checked client-side.
Windows wider than 30 days are split into deterministic sub-windows (the
API caps ranges at 31 days).

Both streams follow keyset `cursor` pagination until `has_next` is false,
sort all windowed rows by `(time field, id)`, and emit 10,000-row
`pa.RecordBatch`s matching `spec.schema` exactly. The whole window is
fetched before the first batch is yielded, so a failed page can never emit
partial results; repeated extraction of an unchanged tenant is
byte-identical.

## API reference

- [Navan developer portal](https://developer.navan.com/)
- [Navan Expense API guide](https://developer.navan.com/api/) — base URL
  and required headers, authentication, generic transactions, audit logs,
  pagination, errors, rate-limit guidance.

Server-side constraints the connector cannot soften (surfaced as the
API's HTTP 400 `message`, never silent truncation):

- transaction date ranges are capped at **93 days** and lookback reaches
  only the first day of the calendar month two months prior;
- audit-log ranges are capped at **31 days** and `to` cannot be in the
  future;
- transaction data may take up to **4 hours** to appear in query results.

Deep historical backfills beyond the lookback are unsupported by the
upstream API itself.

## Authentication and configuration

OAuth 2.0 **client-credentials grant**: the connector POSTs
`grant_type=client_credentials&client_id=…&client_secret=…`
(form-encoded, deliberately **no `scope` parameter** — Navan warns an
explicit scope overrides and limits the token's permissions) to
`https://app.navan.com/ta-auth/oauth/token` once per extract, then sends
`Authorization: Bearer <token>` on every data request. Credentials are
self-provisioned by a Navan admin under **Settings → Integrations** (API
Credential Creation Guide); they come from constructor arguments or the
environment — never hardcoded.

For EU tenants, set the region to `EU`: tokens are requested from
`https://app-fra.navan.com/ta-auth/oauth/token` and every request carries
the mandatory `X-ta-region=EU` header (without it the API returns 500).

HTTP is standard-library `urllib` behind an injectable `transport=` seam,
so tests substitute a fake transport instead of the network.

## Environment variables

Loading goes through `NavanSettings` (a `pydantic-settings` `BaseSettings`
class whose field descriptions name each variable). An explicit constructor
argument always wins over the environment; a missing or invalid value raises
an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_NAVAN_CLIENT_ID` | OAuth 2.0 client-credentials client id | Yes, unless `client_id=` is passed | `NavanConnector(client_id=...)` |
| `BALT_NAVAN_CLIENT_SECRET` | OAuth 2.0 client-credentials client secret | Yes, unless `client_secret=` is passed | `NavanConnector(client_secret=...)` |
| `BALT_NAVAN_REGION` | Tenant region: `US` (default) or `EU` | No (default `US`) | `NavanConnector(region=...)` |

## Streams

### `transactions`

Window field: `transaction_date` (`date32`, partition key). Fixed schema
(see `schemas.py`); declared columns are the generic endpoint's shared
default fields:

| Column | Source | Type |
| --- | --- | --- |
| `_type` | `_type` (concrete transaction family) | string |
| `id` | `id` (primary key) | string |
| `transaction_type` | `transaction_type` | string |
| `activity_type` | `activity_type` | string |
| `transaction_date` | `transaction_date` (window + partition) | date32 |
| `posted_date` | `posted_date` | date32 |
| `amount` | `amount` | string |
| `currency` | `currency` | string |
| `approval_status` | `approval_status` | string |
| `vendor_name` | `vendor_name` | string |
| `employee_id` | `employee_id` | string |
| `department` | `department` | string |
| `modified_timestamp` | `modified_timestamp` | timestamp[us, UTC] |

### `audit_logs`

Window field: `event_timestamp` (`timestamp[us, tz="UTC"]`); `event_date`
is derived (UTC date) as the partition column.

| Column | Source | Type |
| --- | --- | --- |
| `audit_log_uuid` | `audit_log_uuid` (primary key) | string |
| `event_timestamp` | `event_timestamp` (window column) | timestamp[us, UTC] |
| `event_date` | derived: UTC date of `event_timestamp` | date32 |
| `actor_id` / `actor_name` | same | string |
| `company_id` | `company_id` | string |
| `resource_id` / `resource_category` | same | string |
| `event_name` / `resource_operation` | same | string |
| `event_details.*` | `event_details` object flattened (`subject`, `field`, `description`, `old_value`, `new_value`) | string |

Responses are projected to exactly these columns — undeclared fields are
dropped; a declared column absent from every record of a fetched page
raises **before any batch**. Loads use the default
`write_mode="overwrite_partition"` keyed on each stream's `partition_by`,
so callers pass `ExtractWindow(partition_column=...)` matching the table
above and window re-extraction overwrites exactly the touched partitions.

Failures are actionable: 401/403 name the authentication/eligibility
causes, 429 surfaces the response headers (including `ta-request-uuid`)
**without any in-process retry** — backoff belongs to the orchestrator,
which re-runs the same window idempotently.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.navan import NavanConnector

connector = NavanConnector()  # reads BALT_NAVAN_* from the environment
batches = connector.extract(
    "transactions",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="transaction_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations for both streams
- `connector.py` — implementation (config resolution, token exchange,
  transport seam, window slicing, cursor pagination, projection, errors)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_navan_connector.py`.
