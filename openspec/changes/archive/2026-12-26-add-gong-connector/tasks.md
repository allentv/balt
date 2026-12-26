# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/gong/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for the `calls` stream (tz="UTC" timestamps from `started`/`scheduled`, string `call_id`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `GongConnector` with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.gong import GongConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `base_url`/`access_key`/`access_key_secret` override `BALT_GONG_BASE_URL`/`BALT_GONG_ACCESS_KEY`/`BALT_GONG_ACCESS_KEY_SECRET`, missing value raises naming the variable) through a `pydantic-settings` `BaseSettings` class (`GongSettings`, every field description naming its variable) loadable directly from the environment — verify with tests: env used when constructor omits, constructor overrides env, missing config names the `BALT_GONG_*` variable, and `GongSettings()` constructs from env without the connector
- [x] 1.3 Implement `streams()` and unknown-stream lookup raising an error listing configured stream names (mirroring the postgres connector) — verify with tests for the known `calls` stream and the unknown-stream error message
- [x] 1.4 Write `README.md` documenting the endpoint and window mapping (including exact boundary handling and the web-conference scheduled-time caveat), authentication and the three `BALT_GONG_*` variables, the stream schema, plus an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking `https://help.gong.io/apidocs/retrieve-call-data-by-date-range-v2calls-2` and `https://help.gong.io/apidocs/gong-api-overview` — verify: the README names every variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.5 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry describes the `calls` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET {base_url}/v2/calls` with `fromDateTime=start`, `toDateTime=end`, optional `cursor`; `Authorization: Basic base64(accessKey:accessKeySecret)`) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and boundary parameters derived from the window
- [x] 2.2 Implement cursor pagination (re-send the identical request with `records.cursor` until absent) and collect pages before ordering — verify with tests: a multi-page window emits every call, and the second request repeats `fromDateTime`/`toDateTime` with the cursor
- [x] 2.3 Implement the client-side exact `[start, end)` filter on parsed `started` (keep `started == start`, drop `started == end`) independent of API boundary semantics — verify with tests: boundary calls at `start`/`end` are kept/dropped, and a historical window on a later day returns exactly its own calls
- [x] 2.4 Implement spec-driven parsing (missing declared field raises before any batch, undeclared fields such as `url`/`sdrDisposition` dropped) and ascending `started` order with `call_id` tie-break after collecting pages, batched at 10,000 rows — verify with tests: declared-missing-field raises with zero batches, extra Gong fields leave the schema unchanged, and shuffled page order still emits identical batches
- [x] 2.5 Derive `started`/`scheduled` as `timestamp[us, tz="UTC"]` from the offset ISO-8601 strings and derive `event_date` from `started` — verify with a test: a `started` of `2018-02-17T10:30:00+00:00` round-trips to the exact UTC timestamp and date in the emitted batch
- [x] 2.6 Implement the empty-window `404` handling: a 404 from `/v2/calls` completes with zero batches of the declared schema — verify with a test where the fake transport returns 404 for the window and the extract yields zero batches with `spec.schema`

## 3. Error handling

- [x] 3.1 Raise actionable errors for HTTP failures (400 invalid parameter/expired cursor, 401 invalid credentials/scope, 429 with `Retry-After`, 500) including status, endpoint, and the response `errors`/`requestId` context, plus connection errors and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_gong_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(GongConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case (both 200-with-empty-array and documented 404) — verify: zero-row extracts complete with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover error handling (HTTP 401 and malformed payload) — verify: both raise actionable errors with no partial batch
- [x] 4.5 Cover schema drift: an undeclared field added to a call payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/gong/spec.md`.
