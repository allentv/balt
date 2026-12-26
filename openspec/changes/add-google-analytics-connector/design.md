# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern — module-level frozen `StreamSpec`
constants in `schemas.py`, spec-driven projection, constructor-over-
environment config, deterministic ordering, contract tests via
`balt.testing.assert_connector_contract` — and the archived `google-ads`
connector is the closest HTTP SaaS relative: stdlib `urllib` transport with
an injectable seam, a daily `date` dimension over-fetching inclusive bounds
then re-filtering client-side, and a `pydantic-settings` settings class.
Core dependencies are pyarrow and pydantic-settings, so HTTP stays standard
library.

Endpoint facts verified against Google's docs (2026-12-26):

- The GA4 Data API report method is
  `POST https://analyticsdata.googleapis.com/v1beta/properties/{propertyId}:runReport`
  with a JSON body carrying `dateRanges`, `dimensions`, `metrics`, `limit`,
  and `offset`
  (developers.google.com/analytics/devguides/reporting/data/v1/rest/v1beta/properties/runReport).
- `limit` defaults to 10,000 rows and is capped at 250,000 rows per
  request; `offset` advances paging; the response's `rowCount` is the total
  matching rows independent of the page, and subsequent requests must keep
  the body identical except `offset`
  (developers.google.com/analytics/devguides/reporting/data/v1/basics).
- `dateRanges[].startDate`/`endDate` accept `YYYY-MM-DD` strings and are
  **inclusive on both ends** — same source.
- The `date` dimension's value format is `YYYYMMDD`, evaluated in the
  property's time zone; `eventName` is the event-name dimension;
  `eventCount`, `sessions`, `screenPageViews`, `activeUsers`, and
  `newUsers` are standard metric names returned as `TYPE_INTEGER` JSON
  strings (same sources; metric reference:
  developers.google.com/analytics/devguides/reporting/data/v1/rest/v1beta).
- Authentication is OAuth 2.0: `Authorization: Bearer <access token>` with
  the `https://www.googleapis.com/auth/analytics.readonly` scope
  (developers.google.com/analytics/devguides/reporting/data/v1 — overview).

Alternatives considered: the `google-analytics-data` client library
(https://pypi.org/project/google-analytics-data) — rejected: a vendor SDK
is outside the dependency budget (ADR 0003 keeps HTTP stdlib for these
connectors) and hides the transport seam the tests need;
`runRealtimeReport` — rejected: realtime reports ignore historical windows
entirely; `runPivotReport` — rejected: no benefit at daily granularity for
fixed single-dimension streams.

## Goals / Non-Goals

**Goals:**

- A `GoogleAnalyticsConnector` with `name = "google-analytics"` exposing
  three fixed-schema streams (`events`, `sessions`, `active_users`)
  windowed on the daily `date` dimension with exact half-open `[start, end)`
  row selection and deterministic order.
- `runReport` pagination that covers the whole window exactly once.
- Tests green with HTTP fully mocked; no SDK, no token acquisition.

**Non-Goals:**

- OAuth token minting or refresh inside the connector (the access token is
  supplied via constructor/environment; token exchange stays outside).
- Realtime reports, cohort/audience reports, funnel or retention insights,
  user-scoped or event-scoped raw rows, custom dimensions/metrics,
  `runPivotReport`, or user-supplied request bodies.
- Other Google Analytics APIs (Admin API property management, Tag API,
  Search Console).
- Automatic retry/backoff on 429/5xx or quota exhaustion (the orchestrator
  retries; loads are idempotent via `overwrite_partition`).

## Decisions

1. **Package layout follows the postgres/google-ads house pattern**: a new
   `src/balt/connectors/google_analytics/` folder with `__init__.py`
   re-exporting `GoogleAnalyticsConnector` and the declared stream specs,
   `schemas.py` holding three module-level frozen `StreamSpec` constants,
   `connector.py` holding settings, transport, request construction,
   pagination, projection, ordering, and error handling, plus `README.md`
   and `CHANGELOG.md`. The contract gate discovers the class structurally.
2. **stdlib `urllib.request` + `json`, no new HTTP dependency, with an
   injectable transport seam.** The connector calls an HTTP function passed
   to the constructor (`transport=...`), defaulting to the stdlib
   implementation; tests inject a fake returning canned status/body pairs.
   Alternatives: `requests`/`httpx` (breaks the core dependency rule), the
   Google client SDK (see Context).
3. **Window → inclusive date range, then exact client-side re-filter.**
   `extract()` builds `dateRanges` `{startDate, endDate}` purely from
   `ExtractWindow` (never wall clock): both endpoints are the UTC calendar
   dates of `window.start`/`window.end` — inclusive query bounds
   over-fetch at most the two boundary days. Every returned row's
   `event_date` (`YYYYMMDD` → `date32`) is converted to UTC midnight and
   re-checked against `[start, end)` before it becomes a row, so the
   query's inclusivity and the property's time zone never leak into the
   contract. Alternative: trust the query alone — rejected: `endDate` is
   inclusive and would emit the window's end day.
4. **Three streams, one `date` dimension each.** `events` =
   (`date`, `eventName`) × (`eventCount`); `sessions` = (`date`) ×
   (`sessions`, `screenPageViews`); `active_users` = (`date`) ×
   (`activeUsers`, `newUsers`). All three are native `runReport`
   dimension/metric combinations; the requested dimension and metric lists
   are derived from the declared schema so undeclared fields are never
   requested. Alternatives: one wide stream — rejected: incompatible
   metric/dimension combinations across queries; raw event rows — rejected:
   the Data API has no per-event export (see proposal).
5. **Pagination: fixed `limit`, advancing `offset`, stop on `rowCount`.**
   Every request carries `limit = _PAGE_ROWS = 250_000` (the API maximum)
   and the same body; `offset` advances by the number of rows received;
   the loop ends when `offset >= rowCount` or a page returns no rows.
   Alternative: follow the default 10,000-row page size — rejected: more
   requests for identical data at daily-window sizes.
6. **Spec-driven projection and typed metrics.** The response echoes only
   requested dimensions/metrics; parsing reads only declared keys. Metric
   values arrive as JSON strings (`TYPE_INTEGER`) and are converted with
   `int()` to the declared int64 columns; a declared dimension or metric
   missing from a row raises naming stream and field **before any batch**
   (neo4j-style pre-validation), and `kind`/`rowCount`/`metadata`/`totals`
   envelope fields are never projected into rows.
7. **Config: `GoogleAnalyticsSettings` (`pydantic-settings`) +
   constructor override.** `access_token`/`property_id` constructor
   arguments override `BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN` /
   `BALT_GOOGLE_ANALYTICS_PROPERTY_ID`; missing required values raise
   naming the variable. Field descriptions name each variable so settings
   load directly from the environment. The token is never minted or
   refreshed here — operators obtain it outside the connector (same
   posture as google-ads).
8. **Errors preserve context.** Non-2xx responses raise with status,
   endpoint, and Google's `error.message` (expired token, insufficient
   permission, invalid property, quota); a body that is not the expected
   `runReport` JSON raises describing the parse failure. No partial batch
   is emitted from a failed response.
9. **Load shape and order.** Rows are buffered, sorted by
   (`event_date`, `event_name`) for `events` and by `event_date` for the
   single-dimension streams, then flushed in `_BATCH_ROWS = 10_000`
   slices of `pa.RecordBatch.from_pylist(rows, schema=spec.schema)`.
   Every stream declares `event_date` (`date32`) as `partition_by` with
   the default `write_mode="overwrite_partition"`.
10. **Tests fake HTTP at the transport seam.** `tests/test_google_analytics_connector.py`
    injects a fake transport with sanitized inline fixtures and runs the
    five mandated cases through `assert_connector_contract`, plus extras
    for boundary days, pagination across pages, int64 metric conversion,
    drift (extra response fields absent; declared field missing raises
    with zero batches), config precedence and env-var naming, and
    ordering. The contract gate registers a
    `_google_analytics_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, using env credentials and the
    same fake-transport shape.

## Risks / Trade-offs

- [Property time zone ≠ UTC] → the query's `date` is evaluated in the
  property's time zone, but the exact client-side filter interprets the
  row as UTC midnight, keeping the contract UTC-scoped; operators whose
  property days should align differently are expected to align windows to
  UTC days (same trade-off as the archived google-ads connector;
  documented in the README).
- [Sub-day windows vs daily rows] → a row's timestamp is its date's UTC
  midnight, so a window starting mid-day excludes that day's row and a
  window ending mid-day still includes that day's whole row; windows are
  expected to align to UTC days.
- [GA4 reporting latency — data for recent days can change after
  ingestion] → rerunning an unchanged historical window is deterministic
  under the idempotency contract; reconciliation on change happens
  downstream via `overwrite_partition`.
- [Access token expires mid-extract or quota exhausted] → fails fast with
  status and Google's message; the orchestrator retries the window, which
  is idempotent under `overwrite_partition`.
- [Google retires API versions (v1alpha/beta long-lived to date)] → the
  base URL version segment is a single named constant documented in the
  README; upgrading is a one-line change covered by the mocked tests.
- [Large properties exceed one page] → covered by `limit`/`offset`
  pagination through `rowCount`; memory is bounded by the window's row
  count (daily aggregates are small).

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, window mapping, pagination, auth, and ordering are
settled above.
