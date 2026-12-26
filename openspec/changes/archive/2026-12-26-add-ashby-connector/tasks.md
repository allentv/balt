# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/ashby/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` constants for `applications` and `interview_schedules` (tz="UTC" timestamps from `createdAt`/`updatedAt`, string UUID ids, `interview_events` as a string column, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `AshbyConnector` with a module docstring documenting the endpoints, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.ashby import AshbyConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `api_key`/`base_url` override `BALT_ASHBY_API_KEY`/`BALT_ASHBY_BASE_URL`, missing key raises naming the variable, base URL defaults to `https://api.ashbyhq.com`) through a `pydantic-settings` `BaseSettings` class (`AshbySettings`, every field description naming its variable) loadable directly from the environment — verify with tests: env used when constructor omits, constructor overrides env, missing config names `BALT_ASHBY_API_KEY`, and `AshbySettings()` constructs from env without the connector
- [x] 1.3 Implement `streams()` and unknown-stream lookup raising an error listing configured stream names (mirroring the postgres connector) — verify with tests covering both known streams and the unknown-stream error message
- [x] 1.4 Write `README.md` documenting both endpoints, the honest windowing story (no server-side time filter; exact `[start, end)` enforced client-side on `updatedAt`), authentication and the `BALT_ASHBY_*` variables, both stream schemas, plus an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking `https://developers.ashbyhq.com/reference/applicationlist` and `https://developers.ashbyhq.com/reference/pagination-and-incremental-sync` — verify: the README names every variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.5 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoints, streams, and layout introduced by this change) — verify: the changelog exists and its first entry describes both streams

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`POST {base_url}/application.list` and `/interviewSchedule.list` with JSON body `{"limit": N}` on the first page, `Authorization: Basic base64(apiKey + ":")`, `Accept: application/json; version=1`) — verify with tests asserting the fake transport receives the expected URL, headers, and body derived from the window-extraction configuration
- [x] 2.2 Implement cursor pagination (`{"limit", "cursor": nextCursor}` until `moreDataAvailable` is false) and collect pages before ordering — verify with tests: a multi-page window emits every record, and the follow-up request repeats the same body with only the cursor added
- [x] 2.3 Implement the client-side exact `[start, end)` filter on parsed `updatedAt` (keep `updatedAt == start`, drop `updatedAt == end`) with no reliance on `syncToken` — verify with tests: boundary records at `start`/`end` are kept/dropped, and a historical window on a later day returns exactly its own records
- [x] 2.4 Implement spec-driven parsing for both streams (flattened declared columns only; missing declared field raises before any batch; undeclared fields such as `source`/`customFields` dropped) and ascending `updatedAt` order with `id` tie-break after collecting pages, batched at 10,000 rows — verify with tests: declared-missing-field raises with zero batches, extra Ashby fields leave both schemas unchanged, and shuffled page order still emits identical batches
- [x] 2.5 Serialize each schedule's `interviewEvents` array to the `interview_events` column with sorted keys and fixed separators, and derive `event_date` from `updated_at` — verify with a test: two runs over the same fixture emit byte-identical JSON strings and the expected UTC date
- [x] 2.6 Parse `createdAt`/`updatedAt` as `timestamp[us, tz="UTC"]` from Ashby's ISO-8601 values — verify with a test: a value of `2026-04-25T02:46:46.230Z` round-trips to the exact UTC timestamp in the emitted batch

## 3. Error handling

- [x] 3.1 Raise actionable errors for HTTP 401/403 (including `missing_endpoint_permission`), 200 responses with `success: false` and `errors[]` codes (`cursor_invalid`, `next_cursor_expired`), connection failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_ashby_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(AshbyConnector(...), window)` for both streams — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extracts complete with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order, including identical `interview_events` JSON
- [x] 4.4 Cover error handling (403 rejected credentials and malformed payload) — verify: both raise actionable errors with no partial batch
- [x] 4.5 Cover schema drift: an undeclared field added to a payload leaves the streams unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/ashby/spec.md`.
