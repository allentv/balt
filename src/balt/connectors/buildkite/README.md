# Buildkite connector

Extracts the fixed-schema, window-bounded `builds` stream from the Buildkite
REST API into Arrow record batches, so balt pipelines can load CI/CD build
history into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The single stream reads:

```
GET /api/v2/organizations/{org_slug}/builds
    ?created_from=<window start ISO-8601>
    &created_to=<window end ISO-8601>
    &per_page=100&page=<n>
```

Bounds come solely from the `ExtractWindow` (`created_from`/`created_to`) and
are re-checked client-side against the half-open `[start, end)` interval on
every build's `created_at`, so the result never depends on whether the API
treats `created_to` as inclusive. Pages are followed via the `Link:
rel="next"` response header (falling back to a full page without a `Link`
header) until exhausted.

**Deep-page split:** the API rejects pages where `page × per_page > 1000`
(`Listing builds this deep is not supported`). When that budget is hit —
either client-side before issuing the request or via the API's rejection —
the connector splits the query window at its midpoint and re-queries each
half from page 1 with bounded recursion. Because sub-windows are half-open
and client-side filtering is exact, every build in the window is emitted
exactly once, in `created_at` order (build `id` as tie-breaker).

## API reference

The endpoint documented above — `GET /api/v2/organizations/{org_slug}/builds`,
"List builds for an organization" — is covered by the official
[Buildkite REST API reference](https://buildkite.com/docs/apis/rest-api).

Buildkite publishes **no full OpenAPI schema** for the v2 REST API — the only
published OpenAPI document is the Test Engine analytics spec at
<https://api.buildkite.com/v2/analytics/openapi.yaml>, which does not cover
this endpoint — so the connector's request and response handling is written
against the prose REST API docs linked above.

## Authentication

`Authorization: Bearer <api-token>`. Credentials are never hardcoded: they
come from constructor arguments or the environment.

## Environment variables

Loaded through `BuildkiteSettings` (a `pydantic-settings` `BaseSettings`
class whose field descriptions name each variable); an explicit constructor
argument always wins over the environment, and missing configuration raises
an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_BUILDKITE_API_TOKEN` | API token sent as `Authorization: Bearer <token>` | Yes, unless `api_token=` is passed | `BuildkiteConnector(api_token=...)` |
| `BALT_BUILDKITE_ORG_SLUG` | Organization slug in `/api/v2/organizations/{org_slug}/builds` | Yes, unless `org_slug=` is passed | `BuildkiteConnector(org_slug=...)` |

## Stream: `builds`

Fixed schema (see `schemas.py`); all timestamps are `timestamp[us, tz="UTC"]`:

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | string |
| `number` | `number` | string |
| `state` | `state` | string |
| `message` | `message` | string |
| `web_url` | `web_url` | string |
| `branch` | `branch` | string |
| `sha` | `sha` | string |
| `created_at` | `created_at` | timestamp[us, UTC] |
| `started_at` | `started_at` | timestamp[us, UTC] |
| `finished_at` | `finished_at` | timestamp[us, UTC] |
| `event_date` | derived: UTC date of `created_at` | date32 |
| `pipeline.slug` | `pipeline.slug` (flattened) | string |
| `creator.name` | `creator.name` (flattened) | string |
| `creator.email` | `creator.email` (flattened) | string |

Responses are projected to exactly these fields — undeclared fields are
dropped; a declared field absent from a successful response raises before any
batch. Loads use the default `overwrite_partition` write mode keyed on
`event_date`.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.buildkite import BuildkiteConnector

connector = BuildkiteConnector()  # reads BALT_BUILDKITE_* from the environment
batches = connector.extract(
    "builds",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` and `StreamSpec` for `builds`
- `connector.py` — implementation (config resolution, transport seam,
  pagination and window splitting, projection, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_buildkite_connector.py`.
