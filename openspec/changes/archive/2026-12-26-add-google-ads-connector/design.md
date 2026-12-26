# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec`-plus-binding
dataclasses, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings (dependency rule amended 2026-12-26), so HTTP
still comes from the standard library.

Endpoint facts verified against Google's docs (2026-12-26): the current Google
Ads API version is v26 (announced 2026-10-14, latest minor v26.3 on
2026-12-09 — developers.google.com/google-ads/api/docs/release-notes).
Reporting is `POST https://googleads.googleapis.com/v26/customers/{customer_id}/googleAds:searchStream`
with a JSON body `{"query": "<GAQL>"}`; the response is wrapped in a JSON
array of result objects and `pageToken` is not supported (developers.google.com/google-ads/api/rest/common/search).
Required headers: `Authorization: Bearer <access token>` on every call;
`login-customer-id` (no hyphens) when calling through a manager account
(developers.google.com/google-ads/api/rest/auth). Developer tokens were
sunset on 2026-09-09: sending them is optional and ignored by the API
servers, access levels attach to the OAuth Cloud project, and Google will
reject the header in a future major version
(developers.google.com/google-ads/api/docs/api-policy/developer-token) — so
this connector neither requires nor sends a `developer-token` header
(artifact revision 2026-12-26).
Custom date filters use comparison operators or `BETWEEN` with `YYYY-MM-DD`
strings — `DURING` accepts only predefined ranges — and date ranges are
evaluated in the customer's time zone (`customer.time_zone`), not UTC
(developers.google.com/google-ads/api/docs/query/date-ranges).

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream (`campaigns`) windowed on `segments.date`, exact
  half-open `[start, end)` row selection, deterministic order.
- Contract tests green with HTTP fully mocked; `login-customer-id` optional.

**Non-Goals:**

- OAuth token acquisition or refresh inside the connector (the access token is
  supplied via constructor/environment; token exchange stays outside).
- Other resources (ad groups, ads, search terms, geographic segments) or
  user-supplied GAQL.
- Non-date segments (`segments.hour`, `segments.week`, ...), manager-account
  hierarchy traversal, customer reporting (Google Ads Scripts/BigQuery
  reports).
- Automatic retry/backoff on 429/5xx (the orchestrator retries; loads are
  idempotent via `overwrite_partition`).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.** Alternatives:
   `requests`/`httpx` — rejected: would break the core dependency rule
   (pyarrow + pydantic-settings only); the `google-ads` client library —
   rejected: a cloud/vendor SDK is outside the dependency budget and hides
   the transport seam tests need.
2. **Injectable transport seam.** The connector calls an HTTP function passed
   to the constructor (`transport=...`), defaulting to the stdlib
   implementation. Tests inject a fake returning canned status/body pairs.
   Alternative: monkeypatching `urllib` — rejected (brittle).
3. **Window → GAQL date range, then exact client-side re-filter.** `extract()`
   builds `WHERE segments.date >= '<start-date>' AND segments.date <= '<end-date>'`
   purely from `ExtractWindow` (never wall clock; inclusive query bounds
   over-fetch the boundary days), with `ORDER BY segments.date ASC, campaign.id ASC`.
   Each row's `segments.date` is parsed as UTC midnight and re-checked against
   `[start, end)` while building rows, so the query's inclusive bounds and the
   customer time zone's date evaluation never leak into the contract.
   Alternative: trust the query alone — rejected: `BETWEEN` is inclusive at
   both ends and would emit the window's end day.
4. **No pagination; one streamed array.** `searchStream` returns the whole
   result set in a single JSON array of result objects — the connector parses
   every element instead of following cursors. Alternative: `search` with
   `pageToken` — rejected: more requests for the same data with no benefit at
   daily window sizes.
5. **Spec-driven projection via the query itself.** The GAQL `SELECT` list is
   derived from the declared schema (`campaign.id`, `campaign.name`,
   `campaign.status`, `segments.date`, `metrics.impressions`, `metrics.clicks`,
   `metrics.cost_micros`), so undeclared source fields are never requested;
   parsing reads only declared keys, a declared key missing from a row raises
   before any batch, and string-encoded int64 metrics (`impressions`,
   `clicks`, `cost_micros`) are converted to the declared Arrow int64.
6. **Auth and config resolution.** Constructor `access_token` /
   `customer_id` / `login_customer_id` override
   `BALT_GOOGLE_ADS_ACCESS_TOKEN` / `BALT_GOOGLE_ADS_CUSTOMER_ID` /
   `BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID`;
   missing required values raise naming the variable. There is no
   developer-token setting: the credential was sunset on 2026-09-09 and Google
   documents the header as optional and ignored (artifact revision
   2026-12-26). Environment loading goes
   through a `pydantic-settings` `BaseSettings` subclass (`GoogleAdsSettings`)
   whose field descriptions name each variable, so settings load directly from
   the environment. The access token is never minted or refreshed here —
   operators obtain it outside the connector. `customer_id` and
   `login_customer-id` are sent with hyphens stripped.
7. **Errors preserve context.** Non-2xx responses raise with status, endpoint,
   and the Google `error.message` (e.g. expired-token rejections,
   `INVALID_ARGUMENT` query errors); a body that is not the expected JSON array
   raises describing the parse failure. No partial batch is emitted from a
   failed response.
8. **Schema and load shape.** Fixed module-level `StreamSpec` in `schemas.py`:
   `campaign_id`/`campaign_name`/`campaign_status` strings, `segments_date` as
   `timestamp[us, tz="UTC"]` (UTC midnight of the reported day, the row
   timestamp the window filter applies to), metrics as int64, derived
   `event_date` (`date32`) as `partition_by=("event_date",)` with the default
   `write_mode="overwrite_partition"`. Rows are buffered, sorted by
   (`segments_date`, `campaign_id`), and flushed in 10,000-row batches
   (`_BATCH_ROWS` house constant).
9. **Package layout.** `src/balt/connectors/google_ads/` keeps `__init__.py`
   import-only: it re-exports `GoogleAdsConnector`, the stream-binding
   dataclass, and the declared `StreamSpec`. `schemas.py` holds the fixed
   stream schema, `connector.py` holds transport, GAQL construction,
   projection, ordering, and error handling, `README.md` documents the
   endpoint, headers, environment variables, stream schema, and a usage
   example, and `CHANGELOG.md` tracks connector revisions. Alternative:
   folding the implementation back into `__init__.py` — rejected: the required
   layout separates imports, implementation, and docs.

## Risks / Trade-offs

- [Date filters are evaluated in the customer's time zone, not UTC] → the
  query uses inclusive date bounds over-fetching at most one day, and the
  exact client-side `[start, end)` filter on UTC-midnight `segments_date`
  keeps the window contract UTC-scoped; operators whose account days should
  align to local days are expected to align windows to UTC days (documented in
  the README).
- [Sub-day windows vs daily rows] → a row's timestamp is its date's UTC
  midnight, so a window starting mid-day excludes that day's row and a window
  ending mid-day still includes a day whose midnight is inside the window;
  windows are expected to align to UTC days (same trade-off as the postgres
  connector's partial-day partition overwrite).
- [Access token expires mid-extract] → fails fast with the
  status and Google error message; orchestrator retries the window, which is
  idempotent under `overwrite_partition`.
- [Google renames/retires API versions (v18 → v26 to date)] → the base URL
  version segment is a single named constant documented in the README;
  upgrading is a one-line change covered by the mocked tests.
- [GAQL schema drift (field removed or renamed)] → declared-missing-field
  raises with zero batches, per `stream-schema-projection`.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, window mapping, auth headers, and ordering are settled
above.
