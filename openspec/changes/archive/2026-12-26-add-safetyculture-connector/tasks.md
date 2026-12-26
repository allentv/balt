# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/safetyculture/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for the `inspections` stream (tz="UTC" timestamps from RFC 3339 values, `float64` nullable scores, `int64` `duration`, `bool` `archived`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `SafetyCultureConnector` with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.safetyculture import SafetyCultureConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `api_token`/`base_url` override `BALT_SAFETYCULTURE_API_TOKEN`/`BALT_SAFETYCULTURE_BASE_URL`, missing token raises naming the variable, base URL defaults to `https://api.mitti.com`) through a `pydantic-settings` `BaseSettings` class (`SafetyCultureSettings`, every field description naming its variable) loadable directly from the environment — verify with tests: env used when constructor omits, constructor overrides env, missing config names `BALT_SAFETYCULTURE_API_TOKEN`, and `SafetyCultureSettings()` constructs from env without the connector
- [x] 1.3 Implement `streams()` and unknown-stream lookup raising an error listing configured stream names (mirroring the postgres connector) — verify with tests for the known `inspections` stream and the unknown-stream error message
- [x] 1.4 Write `README.md` documenting the endpoint and window mapping (`modified_after`/`modified_before` derived from the window, exact boundary handling, `next_page` followed verbatim), the SafetyCulture→Mitti rebrand and host aliasing, Bearer-token authentication and the `BALT_SAFETYCULTURE_*` variables, the stream schema, plus an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking `https://developer.safetyculture.com/reference/data-feeds` and `https://developer.safetyculture.com/reference/authentication` — verify: the README names every variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.5 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry describes the `inspections` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and first-request construction (`GET {base_url}/feed/inspections` with `modified_after=start`, `modified_before=end` in RFC 3339, `archived=both`, `completed=both`; `Authorization: Bearer <token>`) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and window parameters
- [x] 2.2 Implement `next_page` pagination: request the returned path exactly as given (joined onto the configured host, never re-encoded) until `next_page` is `null` — verify with tests: a multi-page window follows each returned path verbatim, and pagination stops at `null` without a further request
- [x] 2.3 Implement the client-side exact `[start, end)` filter on parsed `modified_at` (keep `modified_at == start`, drop `modified_at == end`) independent of the API's undocumented boundary semantics — verify with tests: boundary inspections at `start`/`end` are kept/dropped, and a historical window on a later day returns exactly its own inspections
- [x] 2.4 Implement spec-driven parsing (missing declared field raises before any batch, undeclared fields such as `document_no`/`web_report_link` dropped) and ascending `modified_at` order with `inspection_id` tie-break after collecting pages, batched at 10,000 rows — verify with tests: declared-missing-field raises with zero batches, extra feed fields leave the schema unchanged, and shuffled page order still emits identical batches
- [x] 2.5 Parse `created_at`/`modified_at`/`date_completed`/`conducted_on` as `timestamp[us, tz="UTC"]` from RFC 3339 values and derive `event_date` from `modified_at` — verify with a test: a value of `2014-01-28T23:14:23.000Z` round-trips to the exact UTC timestamp and date in the emitted batch

## 3. Error handling

- [x] 3.1 Raise actionable errors for HTTP failures (401 invalid/expired token, 429 including `x-ratelimit-*` context), API error payloads in the `{"code", "message", "details"}` shape, connection failures, and malformed JSON or a body missing `metadata`/`data` — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_safetyculture_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(SafetyCultureConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extract (empty `data` array) completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover error handling (HTTP 401 and malformed payload) — verify: both raise actionable errors with no partial batch
- [x] 4.5 Cover schema drift: an undeclared field added to a feed row leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/safetyculture/spec.md`.
