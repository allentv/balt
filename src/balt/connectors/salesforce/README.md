# Salesforce connector

Extracts fixed-schema, window-bounded streams of Salesforce sObject records
into Arrow record batches, so balt pipelines can load CRM data (accounts,
contacts, opportunities, custom objects) into Iceberg, Delta, or flat files.

## Endpoint

`SalesforceConnector` queries the REST API with
`GET {instance_url}/services/data/v68.0/query?q=<url-encoded SOQL>` (API
v68.0, the current release as of 2026-12-26). The SOQL statement selects the
declared columns from the configured sObject, binds the window to the
configured date field, and orders deterministically:

```sql
SELECT Id, CreatedDate, LastModifiedDate FROM Account
WHERE LastModifiedDate >= 2026-05-04T10:00:00Z
  AND LastModifiedDate < 2026-05-04T12:00:01Z
ORDER BY LastModifiedDate ASC, Id ASC
```

When a response reports more results, the connector follows the response's
`nextRecordsUrl` query locator until the API reports `done: true`, so records
beyond the first response batch are still emitted.

## Window mapping

The request bounds come from the `ExtractWindow`: `window.start` is floored
and `window.end` is ceiled to whole seconds because SOQL `dateTime` literals
are second-precision (`YYYY-MM-DDThh:mm:ssZ`, no fractional seconds) — this
can only widen the server-side window. Every record's parsed timestamp is
then re-checked client-side against the exact half-open interval `[start,
end)` while rows are built: a record at exactly `start` is emitted, a record
at exactly `end` is not, regardless of literal precision. Pages arrive in
`ORDER BY` order (`<date_field> ASC, Id ASC`), so rows stream into batches of
10,000 in that order, making reruns of an unchanged window deterministic.

## Authentication

- Constructor: `SalesforceConnector(objects=..., instance_url=...,
  access_token=..., transport=...)`
- Environment: `BALT_SALESFORCE_INSTANCE_URL` and
  `BALT_SALESFORCE_ACCESS_TOKEN` — used when the constructor omits the
  corresponding argument; a constructor value overrides the environment.
  Missing configuration raises an error naming the `BALT_SALESFORCE_*`
  variable.
- Requests send `Authorization: Bearer <access_token>` against the org's
  instance URL; tokens are never hardcoded.
- **OAuth token acquisition happens outside the connector.** Session refresh,
  the JWT bearer flow, and the web server flow are orchestration concerns:
  the connector only consumes an externally supplied instance URL and token.
- Settings class: `SalesforceSettings` (a `pydantic-settings` `BaseSettings`
  subclass) loads the same configuration directly from the environment;
  every field description names its exact variable.

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network).

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_SALESFORCE_INSTANCE_URL` | Salesforce org instance URL the query endpoint is called on | Yes, unless passed to the constructor | `SalesforceConnector(..., instance_url=...)` — an explicit constructor value wins over the environment |
| `BALT_SALESFORCE_ACCESS_TOKEN` | Session token sent as `Authorization: Bearer <token>` on every query request | Yes, unless passed to the constructor | `SalesforceConnector(..., access_token=...)` — an explicit constructor value wins over the environment |

`SalesforceSettings()` reads this table's variables directly from the
environment with no other arguments, and missing configuration raises an
error naming the variable.

## Streams

Streams are declared by the caller, never introspected: each entry of
`objects={"<stream-name>": "<sObject API name>"}` binds one stream name to one
sObject, and `streams()` returns one fixed `StreamSpec` per entry (unknown
stream names raise, listing the configured ones). Object names are validated
against a safe SOQL identifier pattern before any request is issued, and the
window's date field is restricted to `LastModifiedDate` (the default) or
`CreatedDate`. The schema — declared once in `schemas.py` — is:

| Column | Type | Notes |
| --- | --- | --- |
| `id` | `string` | the sObject record id (`Id`) |
| `created_date` | `timestamp[us, tz="UTC"]` | `CreatedDate`, microsecond precision |
| `last_modified_date` | `timestamp[us, tz="UTC"]` | `LastModifiedDate`, microsecond precision |
| `event_date` | `date32` | UTC date of the configured date field; partition column |

Response fields that are not declared (custom fields, `attributes` metadata,
...) are dropped, and a declared field missing from a successful response
raises before any batch is emitted. Loads use
`write_mode="overwrite_partition"` keyed on `event_date`, so windowed reruns
and backfills stay idempotent.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.salesforce import SalesforceConnector

connector = SalesforceConnector(
    objects={"accounts": "Account", "opportunities": "Opportunity"},
    # instance_url/access_token omitted → BALT_SALESFORCE_INSTANCE_URL and
    # BALT_SALESFORCE_ACCESS_TOKEN from the environment
    date_field="LastModifiedDate",  # or "CreatedDate"
)
batches = connector.extract(
    "accounts",
    ExtractWindow(
        start=datetime(2026, 5, 4, tzinfo=timezone.utc),
        end=datetime(2026, 5, 5, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
for batch in batches:
    print(batch.num_rows)
```

## API reference

- [`query` — the SOQL query endpoint](https://developer.salesforce.com/docs/platform/api-rest/guide/resources-query.html) —
  the endpoint this connector calls: SOQL syntax, second-precision `dateTime`
  literals, and the `done`/`records`/`nextRecordsUrl` response fields.
- [Paging through query results with the query locator](https://developer.salesforce.com/docs/platform/api-rest/guide/resources-query-more-results.html) —
  the `nextRecordsUrl` pagination this connector follows until `done: true`.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed stream schema and per-stream `StreamSpec` factory
- `connector.py` — implementation (config resolution, SOQL construction,
  locator pagination, boundary filtering, batching, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/salesforce/spec.md`
after the change is archived; unit tests live in
`tests/test_salesforce_connector.py`.
