# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/github/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `issues` (tz="UTC" timestamps from GitHub's ISO 8601 fields, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `GitHubConnector` with a module docstring documenting the endpoint, auth, API version header, and env vars — verify all five files exist, `python -c "from balt.connectors.github import GitHubConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution through a `pydantic-settings` `BaseSettings` class (`GitHubSettings`: `token` ↔ `BALT_GITHUB_TOKEN`, `repository` ↔ `BALT_GITHUB_REPOSITORY`, every field carrying a description naming its variable) loadable directly from the environment via `GitHubSettings()`, composed with constructor overrides (constructor wins, missing value raises naming the variable), plus `streams()` declaring the single `issues` stream and unknown-stream lookup — verify with tests: settings class constructed directly from env, env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping (including exact boundary handling and pull request exclusion), authentication and every `BALT_GITHUB_*` environment variable, the `issues` stream schema, and a usage example — plus an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking `https://docs.github.com/en/rest/issues/issues#list-repository-issues`, `https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api`, `https://docs.github.com/en/rest/about-the-rest-api/api-versions`, and the OpenAPI schema `https://raw.githubusercontent.com/github/rest-api-description/main/descriptions/api.github.com/api.github.com.json` — verify: the table names every `BALT_GITHUB_*` variable, the links render next to the endpoint they document, and the example shows `extract()` called with an `ExtractWindow`
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry lists the `issues` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET https://api.github.com/repos/{owner}/{repo}/issues` with `state=all`, `sort=updated`, `direction=asc`, `since=<window start ISO 8601>`, `per_page=100`, `page`; headers `Authorization: Bearer <token>`, `Accept: application/vnd.github+json`, `X-GitHub-Api-Version: 2022-11-28`) — verify with a test asserting the fake transport receives the expected URL, headers, and query parameters
- [x] 2.2 Implement `Link`-header pagination (`rel="next"` until absent, with early stop once a page's first issue has `updated_at >= end`), client-side exact `[start, end)` filter on parsed `updated_at` (keep `== start`, drop `== end`), pull request exclusion (drop items with a `pull_request` key), and spec-driven parsing (missing declared field raises before any batch, undeclared fields such as `milestone`/`body_html` dropped) — verify with tests: boundary issues kept/dropped, pull request dropped while a plain issue in the same window is kept, a multi-link window emits all issues, early stop requests no further page, declared-missing-field raises with zero batches, extra response fields absent from output
- [x] 2.3 Parse GitHub's ISO 8601 `created_at`/`updated_at` into `timestamp[us, tz="UTC"]` and derive `event_date` from `updated_at` — verify with a test: a timestamp round-trips to the exact UTC timestamp and date in the emitted batch
- [x] 2.4 Buffer the in-window issues and emit batches of 10,000 ordered by `(updated_at, id)` ascending — verify with a test: issues whose `updated_at` ties across page boundaries are emitted in stable `id` order and the batch schema equals `spec.schema`

## 3. Error handling

- [x] 3.1 Raise actionable errors for non-2xx responses (401 bad credentials, 403 rate limit, 404 unknown repository, 422 validation, other statuses — each with status, endpoint, and the body's `message` where present), transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_github_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(GitHubConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to the payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/github/spec.md`.
