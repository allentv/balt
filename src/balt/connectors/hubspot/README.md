# HubSpot connector

Extracts fixed-schema, window-bounded streams of HubSpot CRM contact records
into Arrow record batches, so balt pipelines can load HubSpot data into
Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads from the CRM Search endpoint:

```
POST https://api.hubspot.com/crm/objects/2026-09/contacts/search
```

The `ExtractWindow` `[start, end)` maps onto one `lastmodifieddate` filter
group (AND) in the search body:

- `lastmodifieddate GTE <start>` — inclusive lower bound, the start floored
  to whole epoch milliseconds,
- `lastmodifieddate LT <end>` — exclusive upper bound, the end ceiled to
  whole epoch milliseconds (floor/ceil can only make the server over-select),
- `sorts: [{propertyName: "lastmodifieddate", direction: "ASCENDING"}]` with
  a client-side `id` tie-breaker — deterministic ordering,
- `limit: 200` with `properties` naming exactly the fields declared by the
  stream schema (undeclared response fields are dropped, never read),
- `after` cursor paged from `paging.next.after` until the response omits it.

Bounds come solely from the `ExtractWindow` argument — never the wall clock —
and a client-side re-check of each parsed `lastmodifieddate` keeps the
half-open semantics exact: a record at the window start is emitted, a record
at the window end is not.

A single search query is capped at **10,000 total results**. When a window's
query reports that cap, the connector bisects the window at its
integer-millisecond midpoint and extracts each half-open sub-window
independently, recursing until every sub-query is under the cap, so no record
is silently truncated (a window that matches the cap but can no longer be
split raises instead). Records are deduplicated by id across pages and
sub-windows, then sorted, before batching.

Note: search reflects the HubSpot search index, which can lag a few seconds
behind writes; windows are expected to be historical and UTC-day aligned, and
the endpoint is rate-limited to five requests per second (a 429 raises an
actionable error — there is no automatic retry).

## Authentication

A private app token with the `crm.objects.contacts.read` scope, sent as
`Authorization: Bearer <token>` on every search request. The token scopes the
request to its portal, so no portal id is configured.

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `HubSpotSettings()` (a `pydantic-settings` `BaseSettings` class)
loads directly from the environment, and the field's description names its
variable:

| Variable                          | Purpose                                                        | Required                            | Constructor override |
| --------------------------------- | -------------------------------------------------------------- | ----------------------------------- | -------------------- |
| `BALT_HUBSPOT_PRIVATE_APP_TOKEN`  | Private app token sent as `Authorization: Bearer` on searches  | Yes — unless `token=` is passed     | `token`              |

Missing required configuration raises a `ValueError` naming
`BALT_HUBSPOT_PRIVATE_APP_TOKEN`. Credentials are never hardcoded.

## Streams

### `contacts`

| Field               | Type                       | Notes                                       |
| ------------------- | -------------------------- | ------------------------------------------- |
| `id`                | `string`                   | primary key                                 |
| `email`             | `string`                   | nullable                                    |
| `firstname`         | `string`                   | nullable                                    |
| `lastname`          | `string`                   | nullable                                    |
| `lifecyclestage`    | `string`                   | nullable (record-level sparsity is not drift)|
| `created_date`      | `timestamp[us, tz="UTC"]`  | source property `createdate`                |
| `last_modified_date`| `timestamp[us, tz="UTC"]`  | window column; source property `lastmodifieddate` |
| `event_date`        | `date32`                   | derived: UTC date of `last_modified_date`   |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so reruns overwrite the same partitions.

The request asks for exactly the declared source properties. A declared
property missing from every record of a successful response raises an error
naming the stream and field before any batch is emitted.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.hubspot import HubSpotConnector

connector = HubSpotConnector()  # token from BALT_HUBSPOT_PRIVATE_APP_TOKEN
batches = connector.extract(
    "contacts",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    ...
```

## API reference

- Contacts guide:
  https://developers.hubspot.com/docs/api-reference/latest/crm/objects/contacts/guide
  — documents the CRM objects endpoint and contact properties.
- Search the CRM:
  https://developers.hubspot.com/docs/api-reference/latest/crm/search-the-crm
  — documents `filterGroups`/`sorts`/`limit`/`after`, epoch-millisecond date
  filters, and the 10,000-result cap.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`HubSpotSettings` config resolution,
  request construction, cursor pagination, cap bisection, dedupe/order,
  error translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/hubspot/spec.md`; unit tests live in
`tests/test_hubspot_connector.py`.
