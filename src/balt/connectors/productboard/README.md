# Productboard connector

Extracts the fixed-schema, window-bounded `features`, `items`, and `notes`
streams from the Productboard REST API v2 into Arrow record batches, so balt
pipelines can load product structure and customer feedback into Iceberg,
Delta, or flat files.

## Install

No optional extra is required — the HTTP transport is standard-library only
and `pydantic-settings` is already a core dependency:

```bash
pip install balt-etl
```

## Endpoint and window mapping

| Stream | Request | Window field | Notes |
| --- | --- | --- | --- |
| `features` | `GET /v2/entities?type[]=feature&type[]=subfeature` | `updatedAt` | half-open `[start, end)` |
| `items` | `GET /v2/entities?type[]=product&type[]=component` | `updatedAt` | the v2 API has no `/items` resource — "items" is product + component |
| `notes` | `GET /v2/notes?createdFrom=<start>&createdTo=<end>` | `createdAt` | server bounds are inclusive; the client-side half-open check is authoritative |

Bounds come solely from the `ExtractWindow`. The entities endpoint documents
no time-range filter, so `features`/`items` page through every entity of
their types and the connector applies the exact half-open `[start, end)` check
on `updatedAt` client-side. The notes endpoint accepts inclusive
`createdFrom`/`createdTo` bounds (ISO-8601, derived only from the window) to
narrow traffic; an inclusive `createdTo` may return a note stamped exactly at
`window.end`, which the authoritative client-side check drops.

Pagination follows each response's `links.next` cursor URL — carrying the
opaque `pageCursor` — verbatim until it is absent; cursors are never
constructed, parsed, or modified, and only documented query parameters are
sent (there is no `limit` parameter in the v2 OpenAPI).

## Authentication

`Authorization: Bearer <token>` against `https://api.productboard.com/v2`
(v2 versioning lives in the URL — no `X-Version` header). Create a personal
access token in Productboard (Settings → API tokens); credentials are never
hardcoded.

## Environment variables

Loaded through `ProductboardSettings` (a `pydantic-settings` `BaseSettings`
class whose field description names the variable); an explicit constructor
argument always wins over the environment, and missing configuration raises
an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_PRODUCTBOARD_API_TOKEN` | Personal access token sent as `Authorization: Bearer <token>` | Yes, unless `api_token=` is passed | `ProductboardConnector(api_token=...)` |

## Streams

All three streams share one fixed schema (see `schemas.py`); all timestamps
are `timestamp[us, tz="UTC"]`:

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | string |
| `type` | entity/note type (`feature`, `product`, `textNote`, …) | string |
| `created_at` | `createdAt` | timestamp[us, UTC] |
| `updated_at` | `updatedAt` | timestamp[us, UTC] |
| `fields` | `fields` as canonical JSON (`sort_keys`, compact separators) | string |
| `event_date` | derived: UTC date of the stream's window field | date32 |

Only these columns are emitted — undeclared source fields never widen the
schema, and a declared column absent from every record of a fetched page
raises naming the stream and column before any batch is emitted. Because the
workspace decides which configured fields exist, every workspace-configured
value travels inside the single `fields` column as canonical JSON (null →
NULL); query nested custom fields with JSON functions in the warehouse.
Loads use the default `overwrite_partition` write mode keyed on `event_date`,
with `id` as the primary key.

## PII redaction

Without the `members:pii:read` scope the API returns the literal
`[redacted]` in place of owner/creator email values. Those strings are
ordinary values inside the `fields` JSON column and pass through unchanged —
pipelines that need real emails must grant the scope to the token.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.productboard import ProductboardConnector

connector = ProductboardConnector()  # reads BALT_PRODUCTBOARD_API_TOKEN
batches = connector.extract(
    "features",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` and `StreamSpec` for `features`, `items`,
  and `notes`
- `connector.py` — implementation (config resolution, transport seam,
  cursor pagination, window filtering, projection, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_productboard_connector.py`.
