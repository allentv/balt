# SafetyCulture connector

Extracts fixed-schema, window-bounded streams of SafetyCulture (Mitti)
inspection metadata into Arrow record batches, so balt pipelines can load
inspection history — field and workplace checks, audits, site walk-throughs —
into Iceberg, Delta, or flat files.

SafetyCulture rebranded to **Mitti**: the connector keeps the `safetyculture`
naming and the `BALT_SAFETYCULTURE_*` environment prefix, while the default
base URL is the API's documented long-term host `https://api.mitti.com`.
The legacy `https://api.safetyculture.io` host remains a working alias with
no shutoff date, so tenants with existing network allowlists can pin either
host via `BALT_SAFETYCULTURE_BASE_URL` or the constructor's `base_url=`.

## Endpoint

`SafetyCultureConnector` reads inspection metadata from the inspections data
feed: `GET {base_url}/feed/inspections` with `archived=both` and
`completed=both` always set, so archived and in-progress inspections are not
silently dropped by the API defaults (`archived=false`). Responses wrap rows
as `{"metadata": {"next_page": ..., "remaining_records": ...}, "data": [...]}`;
pagination follows the `metadata.next_page` path **exactly as returned** —
joined onto the configured host, never constructed or re-encoded — until it
is `null`. Inspection question/answer content (`/feed/inspection_items`),
actions, issues, users, templates, sites, and media downloads are out of
scope.

## Window mapping

The request bounds come straight from the `ExtractWindow`:
`modified_after=start` and `modified_before=end`, formatted as RFC 3339
instants with a `Z` suffix. Because the feed does not document whether those
parameters are inclusive, every inspection's parsed `modified_at` is
re-checked client-side against the half-open interval `[start, end)` while
rows are built: an inspection at exactly `start` is emitted, one at exactly
`end` is not. Page order is not contractual, so collected rows are emitted in
ascending `modified_at` order with `inspection_id` as the tie-breaker in
batches of 10,000, making reruns of an unchanged window deterministic.

## Authentication

- Constructor: `SafetyCultureConnector(api_token=..., base_url=..., transport=...)`
- Environment: `BALT_SAFETYCULTURE_API_TOKEN` — used when the constructor
  omits `api_token`; a constructor value overrides the environment. Missing
  configuration raises an error naming `BALT_SAFETYCULTURE_API_TOKEN`.
- Requests send `Authorization: Bearer <token>`; tokens are never hardcoded.
  Service-user tokens are recommended for long-running integrations.
- Settings class: `SafetyCultureSettings` (a `pydantic-settings`
  `BaseSettings` subclass) loads the same configuration directly from the
  environment; every field description names its exact variable.

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network).

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_SAFETYCULTURE_API_TOKEN` | API token sent as `Authorization: Bearer <token>` on every `/feed/inspections` request | Yes, unless passed to the constructor | `SafetyCultureConnector(api_token=...)` — an explicit constructor value wins over the environment |
| `BALT_SAFETYCULTURE_BASE_URL` | Feed base URL (default `https://api.mitti.com`; pin `https://api.safetyculture.io` for existing allowlists) | No | `SafetyCultureConnector(base_url=...)` — an explicit constructor value wins over the environment |

`SafetyCultureSettings()` reads this table's variables directly from the
environment with no other arguments, and missing configuration raises an
error naming the variable.

## Streams

One fixed stream, `inspections`, declared once in `schemas.py` and never
introspected from the feed (`streams()` returns it; unknown stream names
raise, listing the configured ones). All timestamps are
`timestamp[us, tz="UTC"]` parsed from the feed's RFC 3339 values:

| Column | Type | Feed source | Notes |
| --- | --- | --- | --- |
| `inspection_id` | `string` | `id` | opaque `audit_…` id; ordering tie-breaker |
| `name` | `string` | `name` | missing from a successful response raises |
| `archived` | `bool` | `archived` | `archived=both` keeps these selectable |
| `owner_id` | `string` | `owner_id` | nullable |
| `owner_name` | `string` | `owner_name` | nullable |
| `author_id` | `string` | `author_id` | nullable |
| `author_name` | `string` | `author_name` | nullable |
| `template_id` | `string` | `template_id` | opaque `template_…` id |
| `template_name` | `string` | `template_name` | |
| `score` | `float64` | `score` | nullable |
| `max_score` | `float64` | `max_score` | nullable |
| `score_percentage` | `float64` | `score_percentage` | nullable; sparse rows emit NULL |
| `duration` | `int64` | `duration` | seconds |
| `created_at` | `timestamp[us, tz=UTC]` | `created_at` | RFC 3339 |
| `modified_at` | `timestamp[us, tz=UTC]` | `modified_at` | window column; required per row |
| `date_completed` | `timestamp[us, tz=UTC]` | `date_completed` | nullable |
| `conducted_on` | `timestamp[us, tz=UTC]` | `conducted_on` | nullable |
| `location` | `string` | `location` | site/location text |
| `event_date` | `date32` | derived | UTC date of `modified_at`; partition column |

Response fields that are not declared (`document_no`, `web_report_link`,
`organisation_id`, `personnel`, `date_modified`, …) are dropped; a declared
field absent from every inspection in a successful response raises before any
batch is emitted. Loads default to `write_mode="overwrite_partition"` keyed
on `event_date`, so windowed reruns and backfills stay idempotent.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.safetyculture import SafetyCultureConnector

connector = SafetyCultureConnector()  # token from BALT_SAFETYCULTURE_API_TOKEN
window = ExtractWindow(
    start=datetime(2026, 1, 1, tzinfo=timezone.utc),
    end=datetime(2026, 1, 2, tzinfo=timezone.utc),
    partition_column="event_date",
)
batches = connector.extract("inspections", window)
for batch in batches:
    print(batch.num_rows)
```

## API reference

- [`GET /feed/inspections` (data feeds)](https://developer.safetyculture.com/reference/data-feeds)
  — the endpoint this connector calls, with `modified_after`/`modified_before`,
  the `archived`/`completed` flags, and the `metadata.next_page` pagination
  contract.
- [Authentication](https://developer.safetyculture.com/reference/authentication)
  — Bearer API tokens, service-user recommendations, and the
  `api.mitti.com` / `api.safetyculture.io` hosts.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed stream schema and `StreamSpec`
- `connector.py` — implementation (config resolution, request construction,
  `next_page` pagination, boundary filtering, ordering, batching, errors)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/safetyculture/spec.md`
after the change is archived; unit tests live in
`tests/test_safetyculture_connector.py`.
