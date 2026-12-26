# Google Play Console connector

Extracts fixed-schema, window-bounded streams of Google Play app-quality
metrics (crash and ANR rates) from the Play Developer Reporting API into
Arrow record batches, so balt pipelines can load Play Console vitals into
Iceberg, Delta, or flat files.

## Endpoint

`GooglePlayConsoleConnector` issues `POST` requests to the metric-set query
method of the Play Developer Reporting API:

```
POST https://playdeveloperreporting.googleapis.com/v1beta1/apps/{package}/{metricSet}:query
```

one request stream per configured metric set (`crashRateMetricSet`,
`anrRateMetricSet`), following `nextPageToken` pagination with
`page_size=10000` (the documented maximum) until the API reports no further
token. Requests ask for exactly the dimensions and metrics declared by the
stream's schema.

## Window mapping

The bounds come straight from the `ExtractWindow` — never from the wall
clock — as HOURLY `timeline_spec` bounds in UTC, the only timezone the API
supports for hourly aggregation:

| Window value | Request parameter | Semantics |
| --- | --- | --- |
| `start` floored to the hour | `start_time` | inclusive |
| `end` rounded up to the hour | `end_time` | exclusive |

The API returns whole hourly buckets, and every row's bucket start is
re-checked client-side against the exact half-open interval `[start, end)`: a
row bucketed at exactly `start` is emitted, a row bucketed at exactly `end`
is not. Buckets are atomic — a bucket is emitted by the window containing
its start instant, so consecutive windows extracted back to back cover every
bucket exactly once (a bucket starting at 11:00 belongs to `[10:00, 12:00)`,
not to `[11:00, 13:00)` twice). Sub-hour windows therefore see only buckets
starting inside them; windows expected to align to UTC hours or days keep
every bucket fully inside its partition day.

Pages are collected first, then rows are ordered by `bucket_start` ascending
with the declared dimension columns as tie-breakers and emitted in batches
of 10,000, so reruns of an unchanged window produce identical batches.

## Authentication

- Constructor: `GooglePlayConsoleConnector(package_name=..., access_token=..., transport=...)`
- Environment: `BALT_GOOGLE_PLAY_PACKAGE_NAME` and
  `BALT_GOOGLE_PLAY_ACCESS_TOKEN` — used when the constructor omits the
  matching argument; an explicit constructor value overrides the
  environment. Missing configuration raises an error naming the `BALT_...`
  variable.
- Requests send `Authorization: Bearer <token>`; credentials are never
  hardcoded.
- Settings class: `GooglePlayConsoleSettings` (a `pydantic-settings`
  `BaseSettings` subclass) loads the same configuration directly from the
  environment; every field description names its exact variable.

The access token is a **pre-minted OAuth2 access token** with the
`https://www.googleapis.com/auth/playdeveloperreporting` scope. **Minting and
refreshing tokens are explicitly out of scope for this connector** — exchange
a service account or OAuth flow outside balt (for example
`gcloud auth print-access-token`) and provide the resulting token. The
standard library cannot sign service-account JWTs, which keeps the connector
dependency-free beyond pyarrow and pydantic-settings.

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network).

## Quota and rate limits

Google publishes **no per-method quota table** for the Play Developer
Reporting API; it is subject to default Google API quota behavior
(third-party aggregations report a default of roughly 10 queries per second).
Over-quota and rate-limit responses arrive as HTTP 429 with the Google error
status `RESOURCE_EXHAUSTED` and surface as an actionable error naming the
HTTP status, the reported status, and Google's message. The connector does
not retry in-process: the orchestrator retries the window, which stays
idempotent under `overwrite_partition`.

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_GOOGLE_PLAY_PACKAGE_NAME` | Google Play package name placed in the metric-set query path, e.g. `com.example.app` | Yes, unless passed to the constructor | `GooglePlayConsoleConnector(package_name=...)` — an explicit constructor value wins over the environment |
| `BALT_GOOGLE_PLAY_ACCESS_TOKEN` | Pre-minted OAuth2 access token sent as `Authorization: Bearer <token>` on every request | Yes, unless passed to the constructor | `GooglePlayConsoleConnector(access_token=...)` — an explicit constructor value wins over the environment |

`GooglePlayConsoleSettings()` reads this table's variables directly from the
environment with no other arguments, and missing configuration raises an
error naming the variable.

## Streams

Streams are declared by the caller, never introspected: each entry of
`metric_sets={"<stream-name>": "<metric-set-id>"}` binds one stream name to
one cataloged metric set (defaults: `crash_rate` → `crashRateMetricSet`,
`anr_rate` → `anrRateMetricSet`). `streams()` returns one fixed `StreamSpec`
per entry; an unknown stream name raises listing the configured streams, and
a metric set outside the catalog raises listing the supported ids. The
schemas — declared once in `schemas.py` — are:

| Column | Type | Notes |
| --- | --- | --- |
| `bucket_start` | `timestamp[us, tz="UTC"]` | start of the hourly bucket (`startTime`) |
| `event_date` | `date32` | UTC date of `bucket_start`; partition column |
| `apiLevel` | `string` | dimension (the API types it as a string) |
| `versionCode` | `int64` | dimension; parsed from `int64Value` |
| `deviceModel`, `deviceBrand`, `deviceType`, `countryCode` | `string` | dimensions |
| `crashRate`, `crashRate7dUserWeighted`, `userPerceivedCrashRate`, `distinctUsers` | `float64` | `crash_rate` metrics, parsed from `decimalValue.value` |
| `anrRate`, `userPerceivedAnrRate`, `distinctUsers` | `float64` | `anr_rate` metrics, parsed from `decimalValue.value` |

Only metrics Google documents as supported in HOURLY granularity are
declared: the rolling 28-day weighted rates, `userPerceivedCrashRate7dUserWeighted`,
and the ANR 7-day weighted rates are documented as not supported in hourly
buckets and are excluded. Response fields that are not declared
(`valueLabel`, `aggregationPeriod`, extra dimensions or metrics, ...) are
dropped; a declared field absent from every row of a successful response
raises naming the stream and field before any batch is emitted, while a
field absent from only some rows emits NULL. Loads default to
`write_mode="overwrite_partition"` keyed on `event_date`, so windowed reruns
and backfills stay idempotent.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.google_play_console import GooglePlayConsoleConnector

connector = GooglePlayConsoleConnector(
    package_name="com.example.app",  # or set BALT_GOOGLE_PLAY_PACKAGE_NAME
    access_token=None,               # or set BALT_GOOGLE_PLAY_ACCESS_TOKEN
)
batches = connector.extract(
    "crash_rate",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    print(batch.num_rows)
```

## API reference

- [`Querying Metric Sets`](https://developers.google.com/play/developer/reporting/metricset-queries)
  — how the `:query` method is called, with an example request/response and
  pagination guidance.
- [Play Developer Reporting API discovery document](https://playdeveloperreporting.googleapis.com/$discovery/rest?version=v1beta1)
  — the machine-readable `v1beta1` schema this connector's request bodies and
  projections are pinned against.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed stream schemas, dimension list, and the metric-set catalog
- `connector.py` — implementation (config resolution, request construction,
  pagination, boundary filtering, ordering, batching, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/google-play-console/spec.md` after the change is
archived; unit tests live in `tests/test_google_play_console_connector.py`.
