# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/jira/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `issues` (tz="UTC" timestamps, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `JiraConnector` plus its stream-binding dataclass (spec + Jira field mapping) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.jira import JiraConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `base_url`/`email`/`api_token` override `BALT_JIRA_BASE_URL`/`BALT_JIRA_EMAIL`/`BALT_JIRA_API_TOKEN`, missing value raises naming the variable) and `streams()`/unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping, authentication and every `BALT_JIRA_*` environment variable, the `issues` stream schema, and a usage example — verify: the README names each environment variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry lists the `issues` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and authenticated request construction (Basic `email:api_token`, `fields` = declared projection, `maxResults` page cap) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and `fields` parameter
- [x] 2.2 Implement window-to-JQL translation (`updated >= start AND updated < end ORDER BY updated ASC`, derived solely from `ExtractWindow`), client-side exact `[start, end)` re-filter on parsed `updated`, spec-driven parsing (missing declared field raises before any batch, undeclared fields dropped), and 10,000-row batching — verify with tests: half-open filtering at both boundaries, historical window independent of now, declared-missing-field raises with zero batches, extra response fields absent from output
- [x] 2.3 Implement `nextPageToken` pagination until exhaustion with stable ordering (`updated` asc, issue key tie-break) — verify with a test: a multi-page fake response emits all issues once, in declared order, schema equal to `spec.schema`

## 3. Error handling

- [x] 3.1 Raise actionable errors for 401/403 (with status and endpoint), other non-2xx (status, endpoint, body snippet), transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_jira_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(JiraConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to the payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## 6. Settings class and API surfaces (revision 2026-12-26)

- [x] 6.1 Map environment configuration to a `pydantic-settings` `BaseSettings` class (`JiraSettings`: `base_url` ↔ `BALT_JIRA_BASE_URL`, `email` ↔ `BALT_JIRA_EMAIL`, `api_token` ↔ `BALT_JIRA_API_TOKEN`, every field carrying a description naming its variable) loadable directly from the environment via `JiraSettings()`; config resolution composes it with constructor overrides — an explicit constructor argument still wins over the environment, and missing configuration still raises naming the `BALT_...` variable — verify: a new test constructs the settings class directly from env without the connector, and every existing task 1.2 config-resolution test still passes unchanged
- [x] 6.2 Surface the operator-facing configuration in `README.md`: an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking the Jira Cloud platform REST API v3 reference for `GET /rest/api/3/search/jql` (verify the exact docs URL resolves) and the machine-readable OpenAPI schema `https://developer.atlassian.com/cloud/jira/platform/swagger-v3.v3.json` — verify: the table names every `BALT_JIRA_*` variable and both links render next to the endpoint they document

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/jira/spec.md`.
