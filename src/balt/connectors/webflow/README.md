# Webflow connector

Extracts fixed-schema, window-bounded streams of Webflow sites, CMS
collections, and CMS items into Arrow record batches, so balt pipelines can
load site and content inventories into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads three read-only endpoints of the Webflow Data API v2:

```
GET https://api.webflow.com/v2/sites
GET https://api.webflow.com/v2/sites/{site_id}/collections
GET https://api.webflow.com/v2/collections/{collection_id}/items
```

- `sites` — every site the token can access (single response, no pagination),
- `collections` — the configured site's collections (single response), and
- `items` — every collection of the configured site, one paged read per
  collection with `offset`/`limit` (max 100 per page) advanced until
  `offset >= pagination.total`, each row tagged with its `collection_id`.

All three streams are timestamped resources: a row is emitted **iff** its
`last_updated` lies in the half-open interval `[start, end)`. Bounds derive
solely from the `ExtractWindow` argument — never the wall clock — and the
filter is applied **client-side** to the parsed timestamp: the item
endpoint's date query parameters document no range semantics, so the
connector pages each collection completely before filtering. Consequences:

- `start` is inclusive and `end` exclusive: rows updated exactly at either
  bound are kept only when they fall inside,
- a fully sub-day window selects by the row's timestamp and synthesizes no
  partial rows,
- a window entirely in the past behaves identically on any later day, and
- every failure path (HTTP error, malformed payload, drifted row) raises
  before the first batch, so a failed extract emits **zero** batches.

## API versioning

Current Data API versioning is explicit in the endpoint URI: the connector
pins API v2 by targeting `/v2/` paths only (never the `/beta/` namespace) and
sends `Accept: application/json` on every request. The v1 request headers
`accept-version`/`api_version` were retired in 2022 ("If a version isn't
provided, the API will use the latest API version") and are never sent — nor
is any `X-Webflow-Version`-style header, which the current spec does not
define.

## Authentication and configuration

Every request carries `Authorization: Bearer <access_token>`. The token
(site, Workspace, or OAuth) is acquired outside the connector and needs the
`sites:read` scope (List Sites) and `cms:read` scope (List Collections, List
Items); token exchange and refresh are out of scope. No credential is ever
hardcoded.

HTTP uses the standard library (`urllib`) behind an injectable
`transport=` seam — no extra dependency, and tests substitute a fake
transport instead of the network.

## Environment variables

Configuration resolves constructor argument first, environment variable
second. `WebflowSettings()` (a `pydantic-settings` `BaseSettings` class)
loads these directly from the environment, and each field's description names
its variable:

| Variable                       | Purpose                                                                                | Required                               | Constructor override |
| ------------------------------ | -------------------------------------------------------------------------------------- | -------------------------------------- | -------------------- |
| `BALT_WEBFLOW_ACCESS_TOKEN`    | Webflow Data API token sent as `Authorization: Bearer` on every request                 | Yes — unless `access_token=` is passed | `access_token`       |
| `BALT_WEBFLOW_SITE_ID`         | Site whose collections and CMS items the `collections` and `items` streams read         | Yes — unless `site_id=` is passed      | `site_id`            |

Missing required configuration raises a `ValueError` naming the variable.

## Streams

### `sites`

| Field           | Type                          | Notes                                    |
| --------------- | ----------------------------- | ---------------------------------------- |
| `id`            | `string`                      | entity id (sort order)                   |
| `display_name`  | `string`                      | `displayName`                            |
| `short_name`    | `string`                      | `shortName`                              |
| `workspace_id`  | `string`                      | `workspaceId`                            |
| `time_zone`     | `string`                      | `timeZone`; absent/null → NULL           |
| `created_on`    | `timestamp[us, tz="UTC"]`     | `createdOn`                              |
| `last_updated`  | `timestamp[us, tz="UTC"]`     | window column: `lastUpdated`             |
| `last_published`| `timestamp[us, tz="UTC"]`     | `lastPublished`; absent/null → NULL      |
| `event_date`    | `date32`                      | derived: UTC date of `last_updated`      |

### `collections`

| Field           | Type                          | Notes                                    |
| --------------- | ----------------------------- | ---------------------------------------- |
| `id`            | `string`                      | entity id (sort order)                   |
| `site_id`       | `string`                      | stamped from configuration               |
| `display_name`  | `string`                      | `displayName`                            |
| `singular_name` | `string`                      | `singularName`                           |
| `slug`          | `string`                      |                                          |
| `created_on`    | `timestamp[us, tz="UTC"]`     | `createdOn`                              |
| `last_updated`  | `timestamp[us, tz="UTC"]`     | window column: `lastUpdated`             |
| `fields`        | `string`                      | compact JSON of the field definitions; absent → `[]` |
| `event_date`    | `date32`                      | derived: UTC date of `last_updated`      |

### `items`

| Field           | Type                          | Notes                                    |
| --------------- | ----------------------------- | ---------------------------------------- |
| `id`            | `string`                      | entity id; rows sorted by (`collection_id`, `id`) |
| `collection_id` | `string`                      | stamped from the collection being read   |
| `cms_locale_id` | `string`                      | `cmsLocaleId`; absent/null → NULL        |
| `name`          | `string`                      | promoted from `fieldData.name`           |
| `slug`          | `string`                      | promoted from `fieldData.slug`           |
| `created_on`    | `timestamp[us, tz="UTC"]`     | `createdOn`                              |
| `last_updated`  | `timestamp[us, tz="UTC"]`     | window column: `lastUpdated`             |
| `last_published`| `timestamp[us, tz="UTC"]`     | `lastPublished`; absent/null → NULL      |
| `is_draft`      | `bool`                        | `isDraft`                                |
| `is_archived`   | `bool`                        | `isArchived`                             |
| `field_data`    | `string`                      | the complete `fieldData` object as compact, sort-keyed JSON |
| `event_date`    | `date32`                      | derived: UTC date of `last_updated`      |

All three streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, and rows are emitted in a stable total order
(sites and collections by ascending `id`, items by (`collection_id`, `id`))
so reruns are deterministic. One declared schema fits every collection:
collection-specific CMS content beyond the promoted `name`/`slug` lives in
`field_data`. A declared field absent from a successful response raises an
error naming the stream and field before any batch is emitted; undeclared
response fields are dropped, never widening the schema.

## API reference

- List Sites: https://developers.webflow.com/data/reference/sites/list
- List Collections: https://developers.webflow.com/data/reference/cms/collections/list
- List Items: https://developers.webflow.com/data/reference/cms/collection-items/staged-items/list-items
- API versioning: https://developers.webflow.com/data/reference/versioning
- Authentication: https://developers.webflow.com/data/reference/authentication
- Changelog (2022-06-21, v1 version headers retired):
  https://developers.webflow.com/home/changelog/2022/6/21

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.webflow import WebflowConnector

connector = WebflowConnector()  # credentials from BALT_WEBFLOW_* env vars
batches = connector.extract(
    "items",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 3, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`WebflowSettings` config resolution,
  transport seam, request construction, pagination, projection, ordering,
  error translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_webflow_connector.py`.
