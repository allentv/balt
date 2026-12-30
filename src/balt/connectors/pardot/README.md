# Pardot connector

Window-bounded extraction of Pardot (Salesforce Marketing Cloud Account
Engagement) object records — prospects, opportunities, and any other v5
object collection — as fixed-schema streams for Iceberg, Delta, or flat-file
loads. Queries run against the Account Engagement API v5 sObject-style query
endpoint and are driven entirely by the `ExtractWindow`: server-side date
filters narrow the request, and an exact client-side `[start, end)` re-check
decides every record's fate.

No extra dependency is required (`pip install balt-etl` is enough): HTTP uses
the standard library behind an injectable `transport=` seam.

## Endpoint and window mapping

Each stream binds to one object collection and queries:

```
GET https://pi.pardot.com/api/v5/objects/<collection>
```

The request carries:

- `fields` — the required comma-delimited allow-list, built from the declared
  columns (`id,createdAt,updatedAt`);
- `<date_field>AfterOrEqualTo=<floor(start)>` and
  `<date_field>Before=<ceil(end)>` — second-precision ISO-8601 literals with
  a `+00:00` UTC offset (the `+` is URL-encoded). Flooring `start` and
  ceiling `end` only ever widens the server-side window;
- `orderBy=<date_field> ASC` and `limit=1000`.

Bounds derive from `window.start`/`window.end` only — never the wall clock.
Each record's parsed offset timestamp is converted to UTC and re-checked
against the exact half-open `[start, end)` interval while rows are built:
a record at `start` is emitted, a record at `end` is not, regardless of
literal precision. `event_date` (the partition column) is derived from the
configured date field.

## Authentication and configuration

Authentication sends `Authorization: Bearer <access_token>` plus the
`Pardot-Business-Unit-Id` header against the fixed `https://pi.pardot.com`
base. The access token comes from a Salesforce OAuth flow outside the
connector (refresh-token or authorization-code grant with the `pardot_api`
scope) — balt never acquires or refreshes tokens itself.

## Environment variables

Environment loading goes through `PardotSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`PardotSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_PARDOT_ACCESS_TOKEN` | Salesforce OAuth access token (`pardot_api` scope) | Yes, unless `access_token=` is passed | `access_token` |
| `BALT_PARDOT_BUSINESS_UNIT_ID` | Pardot business unit id sent on every request | Yes, unless `business_unit_id=` is passed | `business_unit_id` |

## Streams

Each stream is a caller-declared binding
`objects={"<stream-name>": "<v5 object collection>"}` (for example
`{"prospects": "prospects", "opportunities": "opportunities"}`); stream names
double as dataset names. Every v5 object collection shares one fixed schema,
declared as code in `schemas.py` and never introspected:

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `id` | `int64` | `id` |
| `created_at` | `timestamp[us, tz=UTC]` | `createdAt` |
| `updated_at` | `timestamp[us, tz=UTC]` | `updatedAt` |
| `event_date` | `date32` | derived: UTC date of the configured date field |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

The window's date field is selected with the constructor's `date_field`
argument, restricted to the allowlist `updatedAt` (default — the incremental
key) and `createdAt`. The object collection name is validated against
`^[A-Za-z][A-Za-z0-9_]*$` before any request is issued.

Response fields beyond the declared columns are dropped; a declared field
missing from a successful response raises before any batch is emitted.

## Pagination and the record-sequence cap

The first request carries the filter, sort, and `limit=1000`. Responses are
`{"values": [...], "nextPageToken": ...}`; each `nextPageToken` follow-up
sends **only** the token and the declared field list (the API rejects any
other parameter beside a token). Pagination ends when no token returns. A
full-size page that comes back tokenless means the API's documented
100,000-record sequence cap was hit — the connector raises an actionable
error naming the cap instead of emitting a truncated window. The documented
remedies are a narrower window, the asynchronous Export API, or relying on
daily-aligned windows (v5 data "isn't always real time", so historical UTC
day windows are expected anyway).

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.pardot import PardotConnector

connector = PardotConnector(
    objects={"prospects": "prospects", "opportunities": "opportunities"},
    # or rely on BALT_PARDOT_ACCESS_TOKEN / BALT_PARDOT_BUSINESS_UNIT_ID
)
batches = connector.extract(
    "prospects",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## API reference

- [Version 5 overview](https://developer.salesforce.com/docs/marketing/pardot/guide/version5overview.html)
  (query endpoint, `fields`/`limit`/`orderBy`, date-filter operators,
  page-token rules, the 100,000-record sequence cap)
- [Prospects v5](https://developer.salesforce.com/docs/marketing/pardot/guide/prospect-v5.html)
- [Opportunities v5](https://developer.salesforce.com/docs/marketing/pardot/guide/opportunity-v5.html)
- [Getting started (auth)](https://developer.salesforce.com/docs/marketing/pardot/guide/getting-started.html)
- [Error codes](https://developer.salesforce.com/docs/marketing/pardot/guide/error-codes.html)

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → query, pagination, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_pardot_connector.py`.
