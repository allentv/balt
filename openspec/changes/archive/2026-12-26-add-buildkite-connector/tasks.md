# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/buildkite/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `builds` (tz="UTC" timestamps, flattened `pipeline`/`creator` columns, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `BuildkiteConnector` plus its stream-binding dataclass (spec + org slug) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.buildkite import BuildkiteConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `api_token`/`org_slug` override `BALT_BUILDKITE_API_TOKEN`/`BALT_BUILDKITE_ORG_SLUG`, missing value raises naming the variable), `streams()`, and unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping (including the deep-page split), authentication and every `BALT_BUILDKITE_*` environment variable, the `builds` stream schema, and a usage example — verify: the README names each environment variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry lists the `builds` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg, fake transport carries canned `Link` headers) and request construction (`GET /api/v2/organizations/{org}/builds`, Bearer auth, `created_from`/`created_to` from the window, `per_page`) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and ISO-8601 window bounds
- [x] 2.2 Implement page iteration (`Link` rel="next", fallback on short page), client-side exact `[start, end)` filter on parsed `created_at`, spec-driven parsing (missing declared field raises before any batch, undeclared fields dropped), stable ordering (`created_at` asc, build id tie-break), and 10,000-row batching — verify with tests: half-open filtering at both boundaries, historical window independent of now, multi-page fetch emits all builds once in order, declared-missing-field raises with zero batches, extra response fields absent from output
- [x] 2.3 Implement deep-page recovery by time splitting: on the deep-page rejection, split the query window at its midpoint, re-query halves from page 1 with bounded recursion, merge in `created_at` order — verify with a test: a fake window that triggers the rejection still emits every build exactly once in order, with no duplicates across halves

## 3. Error handling

- [x] 3.1 Raise actionable errors for 401/403 (with status and endpoint), other non-2xx (status, endpoint, body snippet), transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_buildkite_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(BuildkiteConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to the payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## 6. Settings class and API surfaces (revision 2026-12-26)

- [x] 6.1 Map environment configuration to a `pydantic-settings` `BaseSettings` class (`BuildkiteSettings`: `api_token` ↔ `BALT_BUILDKITE_API_TOKEN`, `org_slug` ↔ `BALT_BUILDKITE_ORG_SLUG`, every field carrying a description naming its variable) loadable directly from the environment via `BuildkiteSettings()`; config resolution composes it with constructor overrides — an explicit constructor argument still wins over the environment, and missing configuration still raises naming the `BALT_...` variable — verify: a new test constructs the settings class directly from env without the connector, and every existing task 1.2 config-resolution test still passes unchanged
- [x] 6.2 Surface the operator-facing configuration in `README.md`: an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking the official REST API docs `https://buildkite.com/docs/apis/rest-api` — Buildkite publishes no full OpenAPI schema for the v2 REST API (only the Test Engine analytics spec at `https://api.buildkite.com/v2/analytics/openapi.yaml`), so state that explicitly — verify: the table names every `BALT_BUILDKITE_*` variable and the docs link renders next to the endpoint it documents

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/buildkite/spec.md`.
