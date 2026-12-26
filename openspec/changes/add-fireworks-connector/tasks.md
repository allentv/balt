# Tasks

## 1. Scaffold and stream declarations

- [ ] 1.1 Create the folder `src/balt/connectors/fireworks/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `serverless_usage`, `dedicated_usage`, and `training_usage` (tz="UTC" timestamps, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `FireworksConnector` plus its stream-binding dataclass (spec + `usageType` + explicit `groupBy`) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.fireworks import FireworksConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [ ] 1.2 Implement config resolution (constructor `api_key`/`account_id` override `BALT_FIREWORKS_API_KEY`/`BALT_FIREWORKS_ACCOUNT_ID`, missing value raises naming the variable), `streams()`, and unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [ ] 1.3 Write `README.md` documenting the endpoint and window mapping (including the 31-day cap), authentication and every `BALT_FIREWORKS_*` environment variable, the three stream schemas, and a usage example — verify: the README names each environment variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [ ] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, streams, and layout introduced by this change) — verify: the changelog exists and its first entry lists all three streams

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET /v1/accounts/{id}/billingUsage`, Bearer auth, stream's `usageType` and explicit `groupBy`, `startTime`/`endTime` from the window) — verify with a test asserting the fake transport receives the expected URL, Authorization header, `usageType`, and `groupBy` values
- [ ] 2.2 Implement 31-day tiling: windows longer than the API cap split into consecutive sub-windows jointly covering `[start, end)`, plus the client-side exact filter `start <= bucket.startTime < end` and spec-driven parsing (proto int64 strings → `int64`, missing declared field raises before any batch, undeclared fields dropped) — verify with tests: a 45-day window issues ≥2 requests whose sub-windows tile the window exactly, a non-numeric counter raises, boundary buckets at `start`/`end` are kept/dropped respectively
- [ ] 2.3 Implement deterministic ordering and 10,000-row batching across sub-window results — verify with a test: concatenated sub-window responses emit rows ordered by `(bucket_start, group-by columns)` with schema equal to `spec.schema`

## 3. Error handling

- [ ] 3.1 Raise actionable errors for 401/403 (with status and endpoint), other non-2xx including a rejected >31-day request, transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed request

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_fireworks_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(FireworksConnector(...), window)` — verify: the contract test passes and returns the expected row counts per stream
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [ ] 4.4 Cover schema drift: an undeclared group key/response field added to the payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes with no new findings
- [ ] 5.2 `pyrefly check src tests` passes with no new findings
- [ ] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/fireworks/spec.md`.
