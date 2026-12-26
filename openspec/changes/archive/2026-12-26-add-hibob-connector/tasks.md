# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/hibob/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for the `time_off_changes` stream (tz="UTC" `created_on`, `date32` `start_date`/`end_date`, `int64` request ids, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `HiBobConnector` with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.hibob import HiBobConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `service_user_id`/`service_token`/`base_url` override `BALT_HIBOB_SERVICE_USER_ID`/`BALT_HIBOB_SERVICE_TOKEN`/`BALT_HIBOB_BASE_URL`, missing value raises naming the variable, base URL defaults to `https://api.hibob.com/v1`) through a `pydantic-settings` `BaseSettings` class (`HiBobSettings`, every field description naming its variable) loadable directly from the environment — verify with tests: env used when constructor omits, constructor overrides env, missing config names the `BALT_HIBOB_*` variable, and `HiBobSettings()` constructs from env without the connector
- [x] 1.3 Implement `streams()` and unknown-stream lookup raising an error listing configured stream names (mirroring the postgres connector) — verify with tests for the known `time_off_changes` stream and the unknown-stream error message
- [x] 1.4 Write `README.md` documenting the endpoint and window mapping (`since`/`to` derived from the window, exact boundary handling, naive-`createdOn`-as-UTC assumption, the 6-month range limit, `includePending=true`), authentication with service-user Basic auth and the `BALT_HIBOB_*` variables, the stream schema, plus an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking `https://apidocs.hibob.com/reference/get_timeoff-requests-changes` and `https://apidocs.hibob.com/reference/authorization` — verify: the README names every variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.5 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry describes the `time_off_changes` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET {base_url}/timeoff/requests/changes` with `since=start`, `to=end`, `includePending=true`; `Authorization: Basic base64(serviceUserId:serviceToken)`) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and window parameters
- [x] 2.2 Implement the client-side exact `[start, end)` filter on parsed `createdOn` (keep `createdOn == start`, drop `createdOn == end`) independent of the API's undocumented boundary semantics — verify with tests: boundary changes at `start`/`end` are kept/dropped, and a historical window on a later day returns exactly its own changes
- [x] 2.3 Validate window length against the API's 6-month `since`/`to` limit before any request, and parse naive `createdOn` values as UTC (honoring an offset when present) — verify with tests: a >6-month window raises naming the limit with no transport call, `2025-08-17T18:29:10.408597` parses to the exact UTC timestamp, and an offset-bearing value parses with its offset
- [x] 2.4 Implement spec-driven parsing (missing declared field raises before any batch, undeclared fields such as the nested `durations` array dropped) and ascending `created_on` order with `request_id`/`change_type` tie-breaks, batched at 10,000 rows — verify with tests: declared-missing-field raises with zero batches, extra HiBob fields leave the schema unchanged, and shuffled response order still emits identical batches

## 3. Error handling

- [x] 3.1 Raise actionable errors for HTTP failures (400 rejected range/format, 401 invalid service-user credentials, 429 rate limiting) with status, endpoint, and response context, plus connection failures and malformed JSON or a body without a `changes` array — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed request

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_hibob_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(HiBobConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extract (`{"changes": []}`) completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover error handling (HTTP 401 and malformed payload) — verify: both raise actionable errors with no partial batch
- [x] 4.5 Cover schema drift: an undeclared field added to a change payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/hibob/spec.md`.
