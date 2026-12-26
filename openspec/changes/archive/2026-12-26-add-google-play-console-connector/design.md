# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` dataclasses,
spec-driven projection per the `stream-schema-projection` capability,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings (dependency rule amended 2026-12-26), so HTTP
still comes from the standard library.

Endpoint facts verified against Google's Play Developer Reporting API
reference and discovery document
(`https://playdeveloperreporting.googleapis.com/$discovery/rest?version=v1beta1`):

- `POST https://playdeveloperreporting.googleapis.com/v1beta1/apps/{package}/crashRateMetricSet:query`
  (path pattern `apps/[^/]+/crashRateMetricSet`) — the same `:query` method
  exists for `anrRateMetricSet` under `vitals`.
- Request body: `timeline_spec` (`aggregation_period`, `start_time`
  **inclusive**, `end_time **exclusive**), `dimensions[]`, `metrics[]`,
  `page_size` (default 1,000; maximum 10,000), `page_token`, `filter`
  (AIP-160).
- `start_time`/`end_time` are `google.type.DateTime` objects
  (`year`/`month`/`day`/`hours`/`minutes`/`seconds` + `timeZone`).
  HOURLY bounds must be hour-aligned and only UTC is supported; DAILY
  buckets are, "due to historical constraints", only
  `America/Los_Angeles` calendar days.
- Response: `{rows: [{start_time, dimensions: [{dimension, stringValue,
  int64Value, valueLabel}], metrics: [{metric, decimalValue: {value}}]}],
  nextPageToken}`.
- Auth: OAuth2 bearer token with scope
  `https://www.googleapis.com/auth/playdeveloperreporting`; failures return
  Google's standard `{"error": {"code", "message", "status"}}` body.
- Quota: Google publishes no per-method quota table for this API; it is
  subject to default Google API quota behavior (third-party aggregations
  report a default of ~10 queries/second), surfacing as HTTP 429 /
  `RESOURCE_EXHAUSTED`.
- The androidpublisher v3 publishing API (verified against its discovery
  document: `applications`, `edits`, `purchases`, `reviews`, `monetization`,
  …) exposes **no** statistics / acquisitions / app-metrics endpoint; Play
  installs and acquisition reports exist only in the Play Console UI and
  BigQuery exports. The Reporting API's metric sets are therefore the only
  public API surface for app metrics, and the one this connector targets.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream per configured metric set (defaults: `crash_rate`
  and `anr_rate`), hourly UTC buckets, exact half-open `[start, end)`
  selection, deterministic batch order.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Installs, acquisitions, store-listing and financial statistics (no public
  API — see Context).
- DAILY aggregation (PT-only buckets misalign with BALT's UTC windows) and
  metrics Google documents as unsupported in HOURLY granularity.
- Anomalies, issues, and release-filter endpoints of the Reporting API.
- Automatic retry/backoff on 429 (the orchestrator retries; loads are
  idempotent under `overwrite_partition`).
- Minting or refreshing OAuth tokens inside the connector (service-account
  or OAuth exchange happens outside, e.g. `gcloud auth print-access-token`).
- Metric sets beyond crash/ANR (the catalog grows by declaring more fixed
  schemas later).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.** Injecting
   an HTTP function via the `transport=` constructor seam (tests pass a
   fake returning canned status/body pairs); alternatives `requests`/
   `httpx` — rejected (core dependency rule), monkeypatching urllib —
   rejected (brittle).
2. **Stream ↔ metric-set binding with a declared catalog.** The constructor
   takes `metric_sets={"<stream>": "<metric-set-id>"}`, defaulting to
   `{"crash_rate": "crashRateMetricSet", "anr_rate": "anrRateMetricSet"}`;
   `schemas.py` declares one fixed schema per catalog entry, `streams()`
   returns one `StreamSpec` per binding, and `extract()` resolves the
   metric set from it. An id without a declared schema raises listing the
   supported metric sets; an unknown stream name raises listing the
   configured streams (mirroring the postgres/slack lookup errors).
   Alternative: one stream per app with metric sets as columns — rejected:
   each metric set has different metrics, so that would force a sparse
   EAV-style schema.
3. **HOURLY aggregation in UTC, then an exact client-side filter.**
   `extract()` derives `start_time` = `window.start` floored to the hour and
   `end_time` = `window.end` rounded up to the hour (both UTC, from the
   window only — never wall clock); each returned row's bucket start is
   re-checked against `[start, end)` while building rows. Hourly buckets are
   atomic: a bucket is emitted by the window containing its start instant,
   so consecutive windows cover every bucket exactly once and the exact
   half-open contract holds on row timestamps. Alternative: DAILY
   aggregation — rejected: its buckets are `America/Los_Angeles` calendar
   days only, which would misalign every UTC partition boundary.
   Sub-hour windows therefore see only buckets starting inside them; the
   boundary hour's data lands with the window containing that hour's start
   (documented in README).
4. **Declared metrics exclude HOURLY-unsupported rolling metrics.** Google
   documents `crashRate28dUserWeighted`, `anrRate7dUserWeighted`, and
   `anrRate28dUserWeighted` as not supported in HOURLY granularity, so the
   fixed schemas declare only HOURLY-compatible metrics (e.g. `crashRate`,
   `crashRate7dUserWeighted`, `userPerceivedCrashRate` and their ANR
   counterparts); the exact column list is pinned in `schemas.py` from the
   discovery document at implementation time.
5. **Spec-driven projection.** The request asks for exactly the declared
   dimensions (e.g. `apiLevel`, `versionCode`, `deviceModel`, `deviceBrand`,
   `deviceType`, `countryCode`) and metrics; parsing reads only declared
   keys — `stringValue`/`int64Value` map to the dimension columns
   (`versionCode` parses to `int64`), `decimalValue.value` parses to
   `float64`. A 200 response whose rows omit a declared field raises naming
   the stream and field before any batch; `valueLabel` and any undeclared
   response fields are dropped, never read.
6. **Ordering requires buffering.** API row order is unspecified, so pages
   are collected (following `nextPageToken` until absent, `page_size=10000`)
   and emitted sorted by `bucket_start` ascending, then the declared
   dimension columns as tie-breakers, batched at 10,000 rows (postgres
   `_BATCH_ROWS`). Windowed extracts are bounded by the orchestrator's
   window slicing, so the buffer is acceptable.
7. **Auth and config resolution.** Constructor `package_name`/`access_token`
   override `BALT_GOOGLE_PLAY_PACKAGE_NAME`/`BALT_GOOGLE_PLAY_ACCESS_TOKEN`;
   environment loading goes through a `pydantic-settings` `BaseSettings`
   subclass (`GooglePlayConsoleSettings`) whose field descriptions name each
   variable, so settings load directly from the environment; missing values
   raise naming the variable. The token is a pre-minted OAuth2 access token
   (scope `androidpublisher`-family scopes are not needed —
   `playdeveloperreporting` is); minting and refresh are out of scope, which
   keeps the connector stdlib-only (the standard library cannot sign
   service-account JWTs).
8. **Errors preserve context.** Google's `error.status`/`error.message`
   (e.g. `PERMISSION_DENIED`, `RESOURCE_EXHAUSTED`, `INVALID_ARGUMENT`)
   are surfaced with the HTTP status and endpoint; non-JSON bodies raise
   with status and body snippet; malformed JSON raises with parse context.
   No partial batch is emitted from a failed page.
9. **Schema and load shape.** Fixed module-level `pa.Schema` per metric
   set: `bucket_start` as `timestamp[us, tz="UTC"]` derived from the row's
   `start_time`, derived `event_date` (`date32`, UTC date of `bucket_start`)
   as `partition_by=("event_date",)` with the default
   `write_mode="overwrite_partition"`; metric rows carry no primary key
   (append-free partition overwrite keeps retries idempotent).
10. **Package layout.** `src/balt/connectors/google_play_console/` keeps
    `__init__.py` import-only: it re-exports `GooglePlayConsoleConnector`,
    the binding dataclass, and the declared `StreamSpec`s. `schemas.py`
    holds the fixed schemas and metric-set catalog, `connector.py` holds
    transport, window mapping, pagination, ordering, and error handling,
    `README.md` documents the endpoint, auth, environment variables,
    quota behavior, stream binding, and a usage example, and `CHANGELOG.md`
    tracks connector revisions. Alternative: folding the implementation into
    `__init__.py` — rejected: the required layout separates imports,
    implementation, and docs.

## Risks / Trade-offs

- [Hourly buckets are atomic and can extend past the window edge] → by
  design each bucket is emitted exactly once by the window containing its
  start (Decision 3); windows expected to align to UTC hours/days keep
  buckets fully inside their partition days.
- [Full-window buffering increases memory on very large windows] → bounded
  by window size (orchestrator slices daily); batches flush at 10,000 rows
  after ordering.
- [429 / quota exhaustion aborts an extract] → fail fast with the Google
  error surfaced; the orchestrator retries the window, idempotent under
  `overwrite_partition`; no in-connector retry policy to get wrong.
- [v1beta1 API surface changes] → fixed schemas plus declared-missing-field
  raising with zero batches catches drift loudly instead of silently
  NULL-filling; README documents the API version.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, stream binding, hourly/UTC window mapping, and auth
boundaries are settled above.
