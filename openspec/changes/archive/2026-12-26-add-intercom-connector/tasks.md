# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/intercom/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `conversations` (tz="UTC" timestamps from UNIX seconds, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `IntercomConnector` with a module docstring documenting the endpoint, auth, `Intercom-Version` header, and env vars — verify all five files exist, `python -c "from balt.connectors.intercom import IntercomConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution through a `pydantic-settings` `BaseSettings` class (`IntercomSettings`: `token` ↔ `BALT_INTERCOM_ACCESS_TOKEN`, `base_url` ↔ `BALT_INTERCOM_BASE_URL` with default `https://api.intercom.io`, every field carrying a description naming its variable) loadable directly from the environment via `IntercomSettings()`, composed with constructor overrides (constructor wins, missing token raises naming the variable), plus `streams()` declaring the single `conversations` stream and unknown-stream lookup — verify with tests: settings class constructed directly from env, env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping (including exact boundary handling and the search-vs-list rationale), authentication and every `BALT_INTERCOM_*` environment variable (including regional hosts for EU/AU workspaces), the `conversations` stream schema, and a usage example — plus an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking `https://developers.intercom.com/docs/references/rest-api/api.intercom.io/conversations/searchconversations`, `https://developers.intercom.com/docs/build-an-integration/learn-more/rest-apis/pagination`, and the machine-readable OpenAPI schema `https://developers.intercom.com/_bundle/docs/references/@2.19/rest-api/api.intercom.io.yaml` — verify: the table names every `BALT_INTERCOM_*` variable, the links render next to the endpoint they document, and the example shows `extract()` called with an `ExtractWindow`
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry lists the `conversations` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg, POST with JSON body) and request construction (`POST {base_url}/conversations/search` with body `query` = AND of `updated_at >= start` and `updated_at < end` (UNIX seconds), `sort: {field: updated_at, order: ascending}`, `pagination: {per_page: 150, starting_after: cursor}`; headers `Authorization: Bearer <token>`, `Content-Type: application/json`, `Intercom-Version: 2.19`) — verify with a test asserting the fake transport receives the expected URL, headers, and body fields (window bounds and sort order)
- [x] 2.2 Implement cursor pagination (`pagination.starting_after` from `pages.next.starting_after` until absent, with early stop once a page's first conversation has `updated_at >= end`), client-side exact `[start, end)` filter on parsed `updated_at` (keep `== start`, drop `== end`), in-run deduplication by `id`, and spec-driven parsing (missing declared field raises before any batch, undeclared fields such as `custom_attributes`/`source.body` dropped) — verify with tests: boundary conversations kept/dropped, a multi-cursor window emits all conversations once, early stop requests no further page, declared-missing-field raises with zero batches, extra response fields absent from output
- [x] 2.3 Parse Intercom's UNIX-second `created_at`/`updated_at` into `timestamp[us, tz="UTC"]` and derive `event_date` from `updated_at` — verify with a test: a timestamp round-trips to the exact UTC timestamp and date in the emitted batch
- [x] 2.4 Buffer the in-window conversations and emit batches of 10,000 ordered by `(updated_at, id)` ascending — verify with a test: conversations whose `updated_at` ties across page boundaries are emitted in stable `id` order and the batch schema equals `spec.schema`

## 3. Error handling

- [x] 3.1 Raise actionable errors for non-2xx responses (400 `invalid_query`/`invalid_field`, 401 `unauthorized`, 403 `api_plan_restricted`, other statuses — each with status, endpoint, and the `error.list` code/message where present), transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_intercom_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(IntercomConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to the payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/intercom/spec.md`.
