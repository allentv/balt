# Zoho connector

Extracts fixed-schema, window-bounded streams of Zoho CRM module records
into Arrow record batches, so balt pipelines can load CRM data (leads,
contacts, accounts, deals, custom modules) into Iceberg, Delta, or flat
files.

No extra dependency is required — HTTP uses the standard library, so the
connector works from a plain `balt` install with no optional extra.

## Endpoint and window mapping

`ZohoConnector` reads through the V8 criteria search:
`GET {api_domain}/crm/v8/{module_api_name}/search?<url-encoded query>` with

```
criteria=((Modified_Time:greater_equal:2026-01-01T10:00:00+00:00)
          and(Modified_Time:less_than:2026-01-01T12:00:01+00:00))
&per_page=200&page=1&sort_by=Modified_Time&sort_order=asc
&approved=both&converted=both
```

The request bounds come solely from the `ExtractWindow` (never the wall
clock): `window.start` is floored and `window.end` is ceiled to whole
seconds because search literals are second-precision — this can only widen
the server-side window. The whole criteria is percent-encoded exactly once
(`:` → `%3A`, the literal `+00:00` offsets → `%2B00:00`, parentheses →
`%28`/`%29`) as documented for search values. Every record's parsed
timestamp is then re-checked client-side against the exact half-open
interval `[start, end)`: a record at exactly `start` is emitted, a record
at exactly `end` is not, regardless of literal precision.
`approved=both`/`converted=both` are always sent because their documented
defaults would silently hide unapproved and converted records.

Pagination follows `page=1,2,…` (`per_page=200`, the API maximum) until a
short page or a `204 No Content` response ends the search. Because a
single criteria search is capped at **2,000 records** (`400 LIMIT_REACHED`),
any page hitting that cap bisects the sub-window at its whole-second
midpoint into gap-free half-open halves that are searched recursively until
every sub-window completes — a sub-window of at most one second that is
still capped raises an actionable error instead of emitting a truncated
stream. Records are deduplicated by `id` across pages and sub-windows and
sorted client-side by `(date field, id)` ascending (the server's single-field
`sort_by` leaves timestamp ties unordered), so reruns of an unchanged window
are deterministic.

## Authentication and configuration

- Constructor: `ZohoConnector(modules=..., api_domain=..., access_token=...,
  date_field=..., transport=...)`
- Environment: `BALT_ZOHO_API_DOMAIN` and `BALT_ZOHO_ACCESS_TOKEN` — used
  when the constructor omits the corresponding argument; a constructor value
  overrides the environment. Missing configuration raises an error naming
  the `BALT_ZOHO_*` variable.
- Requests send `Authorization: Zoho-oauthtoken <access_token>`; tokens are
  never hardcoded.
- **OAuth token generation/refresh happens outside the connector.** The
  authorization-code flow, refresh-token rotation, and the per-datacenter
  accounts-server exchanges are orchestration concerns: the connector only
  consumes an externally supplied API domain and access token. The token
  exchange response's `api_domain` field (or the OAuth `location`
  parameter) tells you which datacenter domain to call.
- Settings class: `ZohoSettings` (a `pydantic-settings` `BaseSettings`
  subclass) loads the same configuration directly from the environment;
  every field description names its exact variable.

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network).

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_ZOHO_API_DOMAIN` | Zoho CRM API datacenter domain the search endpoint is called on | No — defaults to `https://www.zohoapis.com` (US) | `ZohoConnector(..., api_domain=...)` — an explicit constructor value wins over the environment |
| `BALT_ZOHO_ACCESS_TOKEN` | OAuth access token sent as `Authorization: Zoho-oauthtoken <token>` on every request | Yes, unless passed to the constructor | `ZohoConnector(..., access_token=...)` — an explicit constructor value wins over the environment |

`ZohoSettings()` reads this table's variables directly from the environment
with no other arguments, and missing configuration raises an error naming
the variable.

### Regional datacenters

Each datacenter serves its own API domain — the account's domain comes from
the token exchange's `api_domain` field (see Access & Refresh Tokens below)
or the OAuth `location` parameter:

| Datacenter | `BALT_ZOHO_API_DOMAIN` |
| --- | --- |
| US (default) | `https://www.zohoapis.com` |
| EU | `https://www.zohoapis.eu` |
| IN | `https://www.zohoapis.in` |
| AU | `https://www.zohoapis.com.au` |
| JP | `https://www.zohoapis.jp` |
| SA | `https://www.zohoapis.sa` |
| CN | `https://www.zohoapis.com.cn` |

Sandbox and developer environments use their `sandbox.`/`developer.`-prefixed
regional domains.

## Streams

Streams are declared by the caller, never introspected: each entry of
`modules={"<stream-name>": "<module API name>"}` binds one stream name to one
Zoho module, and `streams()` returns one fixed `StreamSpec` per entry (unknown
stream names raise, listing the configured ones). Module API names are
validated against a safe identifier pattern before any request is issued, and
the window's date field is restricted to `Modified_Time` (the default — the
incremental key) or `Created_Time`. The schema — declared once in
`schemas.py` from the system fields every module exposes — is:

| Column | Type | Notes |
| --- | --- | --- |
| `id` | `string` | the record id (`Id`), the API's numeric id normalized to a string |
| `created_time` | `timestamp[us, tz="UTC"]` | `Created_Time`, offset converted to UTC |
| `modified_time` | `timestamp[us, tz="UTC"]` | `Modified_Time`, offset converted to UTC |
| `event_date` | `date32` | UTC date of the configured date field; partition column |

Response fields that are not declared (module fields, `Owner` metadata, …)
are dropped, and a declared field missing from a successful response raises
before any batch is emitted. Loads use `write_mode="overwrite_partition"`
keyed on `event_date`, so windowed reruns and backfills stay idempotent.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.zoho import ZohoConnector

connector = ZohoConnector(
    modules={"leads": "Leads", "contacts": "Contacts"},
    # api_domain/access_token omitted → BALT_ZOHO_API_DOMAIN (default US)
    # and BALT_ZOHO_ACCESS_TOKEN from the environment
    date_field="Modified_Time",  # or "Created_Time"
)
batches = connector.extract(
    "leads",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
for batch in batches:
    print(batch.num_rows)
```

## API reference

- [Search Records (V8)](https://www.zoho.com/crm/developer/docs/api/v8/search-records.html) —
  the endpoint this connector calls: criteria syntax, `page`/`per_page`,
  `sort_by`/`sort_order`, `approved`/`converted`, and the 2,000-record cap.
- [Get Records (V8)](https://www.zoho.com/crm/developer/docs/api/v8/get-records.html) —
  the module listing API sharing `page`/`per_page` semantics and the
  `per_page=200` maximum.
- [Multiple Data Centers](https://www.zoho.com/crm/developer/docs/api/v8/multi-dc.html) —
  the regional API domains in the table above.
- [Access and Refresh Tokens](https://www.zoho.com/crm/developer/docs/api/v8/access-refresh.html) —
  the OAuth flows run outside the connector, including the `api_domain`
  value returned by the token exchange.
- [Status Codes](https://www.zoho.com/crm/developer/docs/api/v8/status-codes.html) —
  HTTP statuses and error bodies (`code` + `message`), including
  `204 No Content` for an empty search and `LIMIT_REACHED` at the cap.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed stream schema and per-stream `StreamSpec` factory
- `connector.py` — implementation (config resolution, criteria construction
  and encoding, pagination, cap bisection, dedupe/order, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/zoho/spec.md`
after the change is archived; unit tests live in
`tests/test_zoho_connector.py`.
