# App Store Connect connector

Extracts fixed-schema, window-bounded App Store sales and subscription daily
reports from Apple's Sales and Trends salesReports endpoint into Arrow record
batches, so balt pipelines can load Apple revenue data into Iceberg, Delta, or
flat files next to their other sources.

## Endpoint

`AppStoreConnectConnector` issues one `GET` per report day against the
synchronous sales reports endpoint:

```
GET https://api.appstoreconnect.apple.com/v1/salesReports
```

with bracketed query filters (URL-encoded):

| Filter | Value |
| --- | --- |
| `filter[reportDate]` | `YYYY-MM-DD`, one request per UTC day spanned by the window |
| `filter[frequency]` | `DAILY` (only frequency supported) |
| `filter[reportType]` | stream-specific: `SALES` / `SUBSCRIPTION` |
| `filter[reportSubType]` | stream-specific: `SUMMARY` / `SUMMARY` |
| `filter[version]` | stream-specific: `1_0` / `1_3` |
| `filter[vendorNumber]` | the configured App Store vendor number (required) |

Requests send `Accept: application/a-gzip`; the response body is a gzipped,
header-labeled TSV. Gzip is sniffed by its `1f 8b` magic rather than trusted
from headers, and rows are projected **by header label** (`csv.DictReader`,
tab-delimited) onto exactly the columns the stream declares — Apple appends
columns across report versions, so undeclared labels (`End Date`, `Promo
Code`, `Parent Identifier`, ...) are dropped and can never widen the output
schema. A declared column missing from the header raises naming the stream
and the column, with zero batches emitted.

## Window mapping

The bounds come straight from the `ExtractWindow` — never from the wall
clock — as one request per UTC calendar day the window spans:

- **Inclusive server-side date.** The endpoint's `filter[reportDate]` bound is
  inclusive, so every day from `start`'s date through `end`'s date (inclusive)
  is fetched.
- **Exact half-open filter client-side.** A row is emitted iff the UTC
  midnight of its `Begin Date` day lies in `[start, end)`. The end boundary
  day is fetched but excluded, so consecutive windows back to back cover every
  report day exactly once.
- **`404` = no report yet, not an error.** A `404` for a date means no report
  is published for that date (no transactions, or Apple has not processed it
  yet) and contributes zero rows; the other dates still extract. Daily
  reports publish after midnight Pacific (generally by 8 a.m. PT), so a
  window covering the newest day simply fills in on the next rerun under
  `overwrite_partition`.
- **Sub-day windows.** Report rows are daily and atomic: a window starting
  mid-day excludes that day's row, and a fully sub-day window yields zero
  rows. Align windows to UTC days for whole-day partitions.

All dates are buffered, parsed, filtered, and sorted before the first batch:
a non-404 HTTP failure, a JSON error body, or a drifted header on any date
aborts the whole extract with zero batches. Rows are ordered deterministically
by ascending `report_date`, then by the remaining declared columns in
declaration order with NULL before any value, and emitted in batches of
10,000 — reruns of an unchanged window produce byte-identical batches.

Report days are labeled in Pacific time while the window contract is UTC;
operators whose financial days are Pacific days align windows to them.

## Authentication

- JWT minting happens **inside the connector, once per extract**: an ES256
  token signed with the account's `.p8` private key, carrying `kid` (key id)
  in the header and `iss` (issuer id), `aud = appstoreconnect-v1`, `iat`, and
  `exp` ≤ 20 minutes after `iat` in the payload. Apple tokens cannot outlive
  20 minutes, so they cannot be pre-minted by a nightly orchestrator.
- ES256 signing needs a crypto backend, so it lives behind the optional
  `app-store-connect` extra:

  ```bash
  pip install "balt-etl[app-store-connect]"
  ```

  The import is lazy; using the connector without the extra raises an error
  naming `balt-etl[app-store-connect]`.
- The `.p8` key file is read at extract time (key rotation is a file swap)
  and its contents never appear in errors. Constructor arguments fall back to
  the environment; an explicit constructor value always wins.

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_APP_STORE_CONNECT_ISSUER_ID` | App Store Connect API issuer id; the JWT `iss` claim | Yes, unless passed to the constructor | `AppStoreConnectConnector(issuer_id=...)` |
| `BALT_APP_STORE_CONNECT_KEY_ID` | API key id carried in the JWT `kid` header | Yes, unless passed to the constructor | `AppStoreConnectConnector(key_id=...)` |
| `BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH` | Filesystem path to the account's `.p8` ES256 private key, read at extract time | Yes, unless passed to the constructor | `AppStoreConnectConnector(private_key_path=...)` |
| `BALT_APP_STORE_CONNECT_VENDOR_NUMBER` | App Store vendor number sent as `filter[vendorNumber]` | Yes, unless passed to the constructor | `AppStoreConnectConnector(vendor_number=...)` |

`AppStoreConnectSettings()` reads this table's variables directly from the
environment with no other arguments; missing configuration raises an error
naming the variable.

## Streams

Two fixed streams, declared once in `schemas.py` (never introspected from the
API):

| Stream | Report configuration | Notes |
| --- | --- | --- |
| `sales` | `SALES` / `SUMMARY` / `DAILY` / `1_0` | revenue core plus nullable `CMB` |
| `subscriptions` | `SUBSCRIPTION` / `SUMMARY` / `DAILY` / `1_3` | revenue core plus `Subscription`, `Period`, nullable `Proceeds Reason` |

Shared columns (Apple header labels):

| Column | Type | Notes |
| --- | --- | --- |
| `report_date` | `date32` | report day parsed from `Begin Date` (`MM/DD/YYYY`) |
| `event_date` | `date32` | derived from `report_date`; partition column |
| `Provider`, `SKU`, `Title`, `Product Type Identifier` | `string` | row dimensions |
| `Units`, `Developer Proceeds`, `Customer Price` | `float64` | documented `DECIMAL(18,2)`, signed (negative = refunds/CMB credits) |
| `Customer Currency`, `Country Code`, `Currency of Proceeds` | `string` | currency context |
| `CMB` (`sales` only) | `string`, nullable | blank outside completed app bundles |
| `Subscription`, `Period` (`subscriptions` only) | `string` | subscription shape |
| `Proceeds Reason` (`subscriptions` only) | `string`, nullable | blank for the standard 70% rate |

Columns whose Apple field table always populates them are `nullable=False` —
an empty value in a row raises instead of NULL-filling. Loads default to
`write_mode="overwrite_partition"` keyed on `event_date`, so windowed reruns
and backfills stay idempotent.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.app_store_connect import AppStoreConnectConnector
from datetime import UTC, datetime

connector = AppStoreConnectConnector()  # reads the BALT_APP_STORE_CONNECT_* variables
batches = connector.extract(
    "sales",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 3, tzinfo=UTC),
    ),
)
for batch in batches:
    print(batch.num_rows)
```

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network).

## API reference

- [`Download sales and trends reports`](https://developer.apple.com/documentation/appstoreconnectapi/get-v1-salesreports)
  — the `GET /v1/salesReports` endpoint, its allowed
  `reportType`/`reportSubType`/`frequency`/`version` combinations, response
  codes, and the `Accept: application/a-gzip` contract.
- [`Summary Sales Report`](https://developer.apple.com/help/app-store-connect/reference/reporting/summary-sales-report/)
  — the field tables this connector's declared columns, types, and
  nullability are pinned against.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `sales`/`subscriptions` stream schemas
- `connector.py` — implementation (config resolution, JWT minting,
  per-date requests, TSV projection, boundary filtering, ordering, batching,
  error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/app-store-connect/spec.md` after the change is
archived; unit tests live in `tests/test_app_store_connect_connector.py`.
