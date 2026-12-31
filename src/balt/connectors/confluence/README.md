# Confluence connector

Extracts fixed-schema, window-bounded streams of Confluence Cloud pages, blog
posts, and spaces into Arrow record batches, so balt pipelines can land wiki
history in Iceberg, Delta, or flat files.

## Endpoint and window mapping

Extraction reads two endpoints and follows the body's `_links.next` cursor URL
until Confluence reports no further page (offsets are deprecated on the search
endpoint — the connector never constructs them):

- `GET /wiki/rest/api/search` for the `pages` and `blogposts` streams
- `GET /wiki/api/v2/spaces` for the `spaces` stream

The `ExtractWindow` maps to request parameters — never to the wall clock. For
the content streams the window becomes a CQL pre-filter that is a deliberate
superset of `[start, end)`:

```
type = <page|blogpost> AND lastmodified >= "<start - 24h>" AND lastmodified < "<end + 24h>" ORDER BY lastmodified asc
```

Bounds are floored/ceiled to whole minutes and widened by ±24 h because CQL
DATE literals are minute-precision and interpreted in the site's configured
timezone; the pre-filter may only over-fetch, never under-fetch. The exact
half-open UTC check runs client-side on every parsed `lastModified`
(`createdAt` for spaces — the v2 listing exposes no server-side date
predicate), so the emitted window is always exactly `[start, end)`. Ordering
is the stream's time value ascending with the immutable content/space id as
tie-breaker, applied as a total order before batches are emitted, so
re-extracting an unchanged window is deterministic.

## API reference

- [`GET /wiki/rest/api/search` — Search content (CQL), Confluence REST API
  v1](https://developer.atlassian.com/cloud/confluence/rest/v1/api-group-search/)
- [`GET /wiki/api/v2/spaces` — Get spaces, Confluence REST API
  v2](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-space/)
- [CQL fields (`lastmodified`, `type`) and date
  literals](https://developer.atlassian.com/cloud/confluence/cql-fields/)
- [Basic auth with an Atlassian account email and API
  token](https://developer.atlassian.com/cloud/confluence/basic-auth-for-rest-apis/)

## Authentication and configuration

Requests use Basic auth built from an Atlassian account email and API token
(`base64(email:api_token)`); Confluence Server/Data Center is out of scope
(API-token auth and the v2 endpoints are Cloud-specific). `base_url` is the
site root (e.g. `https://acme.atlassian.net`); the connector appends the
`/wiki/...` paths.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `ConfluenceSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`ConfluenceSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable                  | Purpose                                            | Required                           | Constructor override |
| ------------------------- | -------------------------------------------------- | ---------------------------------- | -------------------- |
| `BALT_CONFLUENCE_BASE_URL`| Confluence site root, e.g. `https://acme.atlassian.net` | Yes, unless `base_url=` is passed  | `base_url`           |
| `BALT_CONFLUENCE_EMAIL`   | Atlassian account email used for Basic auth        | Yes, unless `email=` is passed     | `email`              |
| `BALT_CONFLUENCE_API_TOKEN`| Atlassian Cloud API token                         | Yes, unless `api_token=` is passed | `api_token`          |

## Streams

Fixed schemas (never introspected); responses are projected to exactly these
fields, and undeclared response fields are dropped. A declared field missing
from a successful response page raises naming the stream and column before any
batch is emitted.

### `pages`

| Column         | Type                    | Confluence source field          |
| -------------- | ----------------------- | -------------------------------- |
| `content_id`   | `string`                | `content.id` (primary key)       |
| `title`        | `string`                | `title`                          |
| `content_type` | `string`                | `content.type` (`page`)          |
| `status`       | `string`                | `content.status`                 |
| `space_key`    | `string`                | `space.key`                      |
| `space_name`   | `string`                | `space.name`                     |
| `page_url`     | `string`                | `url`                            |
| `last_modified`| `timestamp[us, tz=UTC]` | `lastModified` (window column)   |
| `event_date`   | `date32`                | derived: UTC date of `last_modified` |

### `blogposts`

Identical shape to `pages`, extracted with CQL `type = blogpost`
(`content_type` is `blogpost`); `last_modified` is the window column.

### `spaces`

| Column       | Type                    | Confluence source field         |
| ------------ | ----------------------- | ------------------------------- |
| `space_id`   | `string`                | `id` (primary key)              |
| `space_key`  | `string`                | `key`                           |
| `name`       | `string`                | `name`                          |
| `space_type` | `string`                | `type`                          |
| `status`     | `string`                | `status`                        |
| `created_at` | `timestamp[us, tz=UTC]` | `createdAt` (window column)     |
| `event_date` | `date32`                | derived: UTC date of `created_at` |

All three streams load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.confluence import ConfluenceConnector

connector = ConfluenceConnector()  # or base_url=..., email=..., api_token=...
batches = connector.extract(
    "pages",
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
- `connector.py` — implementation (config resolution, transport, window → CQL,
  cursor pagination, projection, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_confluence_connector.py`.
