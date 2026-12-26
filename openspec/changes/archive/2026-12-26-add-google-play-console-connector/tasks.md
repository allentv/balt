# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/google_play_console/` with
  the required layout — `__init__.py` (public re-exports only),
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py`
  holds the module-level fixed `pa.Schema`/`StreamSpec` per cataloged metric
  set (`bucket_start` tz="UTC", derived `event_date`, dimension columns,
  `float64` metric columns, `partition_by=("event_date",)`, default
  `overwrite_partition`) plus the metric-set catalog
  (`crashRateMetricSet`, `anrRateMetricSet`), and `connector.py` holds
  `GooglePlayConsoleConnector` plus its binding dataclass with a module
  docstring documenting the endpoint, auth, and env vars — verify all five
  files exist, `python -c "from balt.connectors.google_play_console import GooglePlayConsoleConnector"`
  succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `package_name`/
  `access_token` override `BALT_GOOGLE_PLAY_PACKAGE_NAME`/
  `BALT_GOOGLE_PLAY_ACCESS_TOKEN`, loaded through the
  `GooglePlayConsoleSettings` `BaseSettings` class whose field descriptions
  name each variable; missing value raises naming the variable), the
  `metric_sets` binding with its crash/ANR defaults, `streams()`,
  unknown-stream lookup, and the unsupported-metric-set error listing the
  catalog — verify with tests: env used when constructor omits, constructor
  overrides env, missing config names the `BALT_...` variable, settings
  class constructs directly from env without the connector, unknown stream
  lists configured names, unsupported metric set lists supported ids
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping
  (HOURLY UTC buckets, inclusive `start_time` / exclusive `end_time`,
  exact client-side `[start, end)` filter, bucket-to-window assignment),
  authentication and `BALT_GOOGLE_PLAY_PACKAGE_NAME`/
  `BALT_GOOGLE_PLAY_ACCESS_TOKEN` with OAuth token minting and refresh
  explicitly out of scope, Google's quota/rate-limit behavior for this API
  (no published per-method quota table; 429 `RESOURCE_EXHAUSTED` surfaces
  as an actionable error), the stream-to-metric-set binding and stream
  schemas, an `## Environment variables` table (variable, purpose, required,
  constructor override), an `## API reference` section linking
  `https://developers.google.com/play/developer/reporting/metricset-queries`
  and the discovery document
  `https://playdeveloperreporting.googleapis.com/$discovery/rest?version=v1beta1`,
  and a usage example — verify: the README names the environment variables
  handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry
  (endpoint, metric-set streams, and layout introduced by this change) —
  verify: the changelog exists and its first entry describes the hourly
  vitals streams

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
  `transport=` constructor arg) and request construction
  (`POST https://playdeveloperreporting.googleapis.com/v1beta1/apps/{package}/{metricSet}:query`,
  `Authorization: Bearer <token>`, body with `timeline_spec`
  (`aggregation_period: "HOURLY"`, `start_time` = window.start floored to
  the hour, `end_time` = window.end rounded up to the hour, UTC),
  `dimensions` and `metrics` equal to the declared schema's columns,
  `page_size`) — verify with a test asserting the fake transport receives
  the expected URL, Authorization header, and hour-aligned boundary
  parameters derived from the window
- [x] 2.2 Implement `nextPageToken` pagination until absent, the client-side
  exact `[start, end)` filter on each row's bucket start (keep
  `bucket_start == start`, drop `bucket_start == end`), spec-driven parsing
  (a row missing a declared dimension or metric raises before any batch;
  undeclared response fields such as `valueLabel` dropped), and ordering by
  `bucket_start` ascending with declared dimension columns as tie-breakers
  after collecting pages (batches of 10,000) — verify with tests: boundary
  buckets at `start`/`end` kept/dropped, multiple pages emit all rows once
  in sorted order, declared-missing-field raises with zero batches
- [x] 2.3 Derive typed values and `event_date`: parse `decimalValue.value`
  to `float64`, `int64Value` dimensions (e.g. `versionCode`) to `int64`,
  and `event_date` as the UTC date of `bucket_start` — verify with a test:
  a row bucketed at `2026-03-01T14:00:00Z` with decimal `"0.0042"` emits
  the exact timestamp, date, and metric value in the batch

## 3. Error handling

- [x] 3.1 Raise actionable errors for Google API error bodies —
  `PERMISSION_DENIED` (403), `RESOURCE_EXHAUSTED` (429 quota/rate limit),
  `INVALID_ARGUMENT` (400, rejected dimension/metric/timeline field) —
  including the reported `status` and `message` — verify with tests: each
  failure mode raises the expected error type and message naming the status
- [x] 3.2 Raise actionable errors for HTTP-level failures (non-JSON error
  bodies carry status, endpoint, and body snippet) and malformed JSON, with
  no partial batch emitted from a failed page — verify with tests: each
  failure mode raises the expected error type and zero batches are yielded

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_google_play_console_connector.py` with sanitized
  inline JSON fixtures and a fake transport covering the populated-window
  case via `assert_connector_contract(GooglePlayConsoleConnector(...), window)`
  — verify: the contract test passes and returns the expected row counts
  per configured stream
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes
  with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window
  emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared dimension added to a row payload
  leaves the stream unchanged, and a declared metric missing from every row
  raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including
  `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta
  landed in `openspec/specs/connectors/google-play-console/spec.md`.
