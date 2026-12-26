# Xero connector

Extracts the fixed-schema, window-bounded `invoices`, `contacts`, and `payments`
streams from the Xero Accounting API into Arrow record batches, so balt
pipelines can load accounting data (AR/AP analytics, contact dimension tables,
cash application) into Iceberg, Delta, or flat files.

## Install

No extra required — plain `pip install balt-etl`. The HTTP transport is
standard-library only (`urllib` behind an injectable `transport=` seam), so
there is no `balt-etl[xero]` optional dependency.

## Endpoint and window mapping

The three streams read:

```
GET https://api.xero.com/api.xro/2.0/Invoices?where=…&page=<n>&pageSize=100
GET https://api.xero.com/api.xro/2.0/Contacts?where=…&page=<n>&pageSize=100
GET https://api.xero.com/api.xro/2.0/Payments?where=…&page=<n>&pageSize=100
```

Every request carries a server-side pre-filter:

```
where=UpdatedDateUTC>=DateTime(YYYY,MM,DD) and UpdatedDateUTC<DateTime(YYYY,MM,DD)
```

with the day literals floored from `window.start` and ceiled from
`window.end`, then widened by one calendar day per side — the `DateTime(...)`
literal's timezone interpretation is undocumented, and over-inclusion is
harmless because every record is re-checked exactly against the half-open
`[start, end)` interval on `UpdatedDateUTC` client-side (the authoritative
check; no under-inclusion is possible). Bounds derive solely from the
`ExtractWindow` — the connector never reads wall-clock time.

Pagination is explicit `page=1,2,…` with `pageSize=100` under the API's
default deterministic order (`UpdatedDateUTC ASC, <id> ASC`, applied by
default to keep pages consistent); the connector deliberately sends no
`order` parameter. It stops at a short page or the `pagination.pageCount`
reported by the envelope, rejects malformed envelopes before any batch, then
sorts all rows by `(UpdatedDateUTC, id)` and emits 10,000-row batches — so
reruns against an unchanged organisation are byte-identical. All rows are
materialized before the first batch: a failed page or schema-drift error
emits zero batches.

## API reference

- [Invoices](https://developer.xero.com/documentation/api/accounting/invoices/)
- [Contacts](https://developer.xero.com/documentation/api/accounting/contacts/)
- [Payments](https://developer.xero.com/documentation/api/accounting/payments/)
- [Requests and responses / `where` filter](https://developer.xero.com/documentation/api/accounting/requests-and-responses)
- [Paging best practice](https://developer.xero.com/documentation/best-practices/api-call-efficiencies/paging)
- [Rate limits](https://developer.xero.com/documentation/guides/oauth2/limits)

## Authentication and configuration

OAuth 2.0 authorization code grant lineage (the standard flow for server-side
apps that can store a client secret) with a refresh token — not PKCE, not
client credentials (which only reach non-tenanted endpoints).

Required scopes on the one-time authorization: `accounting.transactions.read`
(invoices, payments), `accounting.contacts.read` (contacts), and
`offline_access` (refresh token).

The operator runs the browser authorization **once per tenant** during setup
and stores the resulting refresh token in the file named by
`BALT_XERO_REFRESH_TOKEN_FILE`. Each `extract()` then:

1. reads the stored refresh token from that file;
2. `POST https://identity.xero.com/connect/token` with HTTP Basic
   `client_id:client_secret` and `grant_type=refresh_token` (once per extract);
3. writes the rotated refresh token back to the file atomically (temp file +
   `os.replace`, mode 0600) — Xero invalidates the presented refresh token on
   every successful refresh (30-minute grace window only), so the file *is*
   the contract;
4. sends `Authorization: Bearer <access_token>`, `Xero-Tenant-Id`, and
   `Accept: application/json` on every data request. Only `GET` is ever sent
   to the Accounting API.

Operational rules:

- **Single writer per tenant.** Two extractors refreshing the same file
  concurrently can lose one rotated token (last write wins); keep exactly one
  writer per refresh-token file.
- **60-day idle expiry.** Refresh at least every 60 days or the refresh token
  expires and the tenant must re-authorize; the connector reports the token
  endpoint's `invalid_grant` body verbatim (naming the refresh-token file)
  rather than attempting interactive recovery.
- Failures are translated, never retried in-process: HTTP errors name the
  endpoint and status, HTTP 429 additionally surfaces `X-Rate-Limit-Problem`,
  `Retry-After`, and `X-MinLimit-Remaining`, and connection failures raise a
  chained `ConnectionError`. The orchestrator re-runs the same window, which
  stays idempotent.

## Environment variables

Loaded through `XeroSettings` (a `pydantic-settings` `BaseSettings` class
whose field descriptions name each variable); an explicit constructor argument
always wins over the environment, and missing configuration raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_XERO_CLIENT_ID` | OAuth 2.0 client id (HTTP Basic on the token endpoint) | Yes, unless `client_id=` is passed | `XeroConnector(client_id=...)` |
| `BALT_XERO_CLIENT_SECRET` | OAuth 2.0 client secret (HTTP Basic on the token endpoint) | Yes, unless `client_secret=` is passed | `XeroConnector(client_secret=...)` |
| `BALT_XERO_TENANT_ID` | Tenant id sent as the `Xero-Tenant-Id` header | Yes, unless `tenant_id=` is passed | `XeroConnector(tenant_id=...)` |
| `BALT_XERO_REFRESH_TOKEN_FILE` | File holding the current refresh token (rotation is written back) | Yes, unless `refresh_token_file=` is passed | `XeroConnector(refresh_token_file=...)` |

## Streams

All three streams window on `UpdatedDateUTC` (Xero's incremental-sync key;
mutable by design so corrections re-enter windows), project exactly the
declared columns (undeclared fields such as `LineItems` and `Warnings` are
dropped), and derive `event_date` (the UTC date of `UpdatedDateUTC`) as the
partition column. All timestamps are `timestamp[us, tz="UTC"]`.

### `invoices`

| Column | Source | Type |
| --- | --- | --- |
| `invoice_id` | `InvoiceID` (primary key) | string |
| `invoice_number` | `InvoiceNumber` | string |
| `type` | `Type` | string |
| `status` | `Status` | string |
| `invoice_date` | `DateString` | date32 |
| `due_date` | `DueDateString` | date32 |
| `currency_code` | `CurrencyCode` | string |
| `subtotal` | `SubTotal` | float64 |
| `total` | `Total` | float64 |
| `total_tax` | `TotalTax` | float64 |
| `amount_paid` | `AmountPaid` | float64 |
| `amount_due` | `AmountDue` | float64 |
| `contact_id` | `Contact.ContactID` | string |
| `contact_name` | `Contact.Name` | string |
| `updated_date_utc` | `UpdatedDateUTC` (MSJSON `/Date(<ms>+0000)/`) | timestamp[us, UTC] |
| `event_date` | derived: UTC date of `updated_date_utc` | date32 |

### `contacts`

| Column | Source | Type |
| --- | --- | --- |
| `contact_id` | `ContactID` (primary key) | string |
| `contact_status` | `ContactStatus` | string |
| `name` | `Name` | string |
| `email_address` | `EmailAddress` | string |
| `is_supplier` | `IsSupplier` | bool |
| `is_customer` | `IsCustomer` | bool |
| `default_currency` | `DefaultCurrency` | string |
| `updated_date_utc` | `UpdatedDateUTC` | timestamp[us, UTC] |
| `event_date` | derived: UTC date of `updated_date_utc` | date32 |

Contacts carry no document or creation date at all — `UpdatedDateUTC` is
their only timestamp.

### `payments`

| Column | Source | Type |
| --- | --- | --- |
| `payment_id` | `PaymentID` (primary key) | string |
| `payment_date` | `Date` | date32 |
| `amount` | `Amount` | float64 |
| `reference` | `Reference` | string |
| `status` | `Status` | string |
| `payment_type` | `PaymentType` | string |
| `is_reconciled` | `IsReconciled` | bool |
| `updated_date_utc` | `UpdatedDateUTC` | timestamp[us, UTC] |
| `event_date` | derived: UTC date of `updated_date_utc` | date32 |

Schema drift follows the house rules: undeclared source fields leave the
stream unchanged; a declared column absent from every record of a fetched page
raises naming the stream and column, with zero batches emitted (never
NULL-filled); a column missing from only some records emits NULL for those
rows. Loads use the default `overwrite_partition` write mode keyed on
`event_date`, so window re-extraction overwrites exactly the touched
partitions.

## Rate limits and behaviour notes

Xero's per-tenant limits (60 calls/minute, 5 concurrent, 1,000–5,000/day by
plan) are designed around, not fought: requests are strictly sequential, the
`where` pre-filter plus `pageSize=100` minimise request count, and one token
refresh happens per `extract()`. On HTTP 429 the connector raises an
actionable error carrying `X-Rate-Limit-Problem`, `Retry-After`, and
`X-MinLimit-Remaining` verbatim — with **no in-process retry and no sleeping**;
the orchestrator's idempotent rerun of the same window is the retry layer.

Documented source caveat: **`UpdatedDateUTC` does not bump on every edit**
(Xero: `DueDate`/`SentToContact` edits on partially paid transactions, contact
`Balances`/`IsSupplier`/`IsCustomer`). Change-data-capture windows can miss
those specific edits; full re-snapshots via narrow-to-wide window backfills
remain available.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.xero import XeroConnector

connector = XeroConnector()  # reads BALT_XERO_* from the environment
batches = connector.extract(
    "invoices",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` and `StreamSpec` declarations for the
  three streams
- `connector.py` — implementation (settings resolution, token refresh and
  rotation, transport seam, `where`/pagination, parsing, projection, error
  translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_xero_connector.py`.