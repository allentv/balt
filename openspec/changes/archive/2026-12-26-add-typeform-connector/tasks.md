# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/typeform/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for one stream per configured form (tz="UTC" `submitted_at`/`landed_at`, canonical-JSON `answers_json`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `TypeformConnector` plus its stream-binding dataclass (spec + form id) with a module docstring documenting the endpoint, auth, and env var — verify all five files exist, `python -c "from balt.connectors.typeform import TypeformConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `token` overrides `BALT_TYPEFORM_TOKEN` via the `TypeformSettings` `BaseSettings` class whose field description names the variable, missing value raises naming the variable), the `forms={"<stream>": "<form-id>"}` binding, `streams()`, and unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the `BALT_...` variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping (inclusive `since`/`until` with exact client-side boundary handling), authentication and `BALT_TYPEFORM_TOKEN` (personal access token or OAuth token, acquired outside the connector), the ~30-minute submission lag caveat, an `## Environment variables` table (variable, purpose, required, constructor override) naming `BALT_TYPEFORM_TOKEN`, the stream-to-form binding and stream schema, a usage example with `ExtractWindow`, and an `## API reference` section linking `https://developer.typeform.com/developers/responses/reference/retrieve-responses/` and `https://developer.typeform.com/developers/responses/walkthroughs/` — verify: the README names the environment variable handled in task 1.2, shows `extract()` called with an `ExtractWindow`, and both doc links render next to the endpoint they document
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream binding, and layout introduced by this change) — verify: the changelog exists and its first entry describes the per-form response streams

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET https://api.typeform.com/forms/{form_id}/responses` with `since=floor(start)`, `until=ceil(end)` in `YYYY-MM-DDTHH:MM:SS` UTC form, `page_size=1000`, `sort=submitted_at,asc`, `response_type=completed`, `after=<cursor>`; Bearer auth) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and boundary parameters (floored start, ceiled end)
- [x] 2.2 Implement token-cursor pagination (`after=<last item token>` until a page returns fewer than `page_size` items), client-side exact `[start, end)` filter on parsed `submitted_at` (keep `== start`, drop `== end`), spec-driven parsing (missing declared field raises before any batch, undeclared fields such as `metadata`/`hidden`/`calculated` dropped), dedupe by `response_id`, ascending (`submitted_at`, `response_id`) ordering after collecting pages (batches of 10,000) — verify with tests: boundary responses at `start`/`end` kept/dropped, multi-page window follows cursors and emits all responses, a response repeated across a page boundary is emitted once, declared-missing-field raises with zero batches, a >10,000-row window flushes multiple batches
- [x] 2.3 Derive `event_date` from `submitted_at` and serialize `answers` to canonical JSON (sorted keys) — verify with a test: a `submitted_at` of `2026-05-04T10:11:12Z` round-trips to the exact UTC timestamp and date, and equal answer payloads in two runs serialize to the identical string

## 3. Error handling

- [x] 3.1 Raise actionable errors for HTTP-level failures (401 rejected token, 404 unknown form naming the form id, 429 rate limiting) and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_typeform_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(TypeformConnector(...), window)` — verify: the contract test passes and returns the expected row counts per configured form
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to a response payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/typeform/spec.md`.
