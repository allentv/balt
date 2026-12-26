# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/zuora/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `invoices` (tz="UTC" timestamps, `date32` invoice/due dates, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `ZuoraConnector` plus its stream-binding dataclass (spec + object query binding) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.zuora import ZuoraConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `client_id`/`client_secret`/`host` override `BALT_ZUORA_CLIENT_ID`/`BALT_ZUORA_CLIENT_SECRET`/`BALT_ZUORA_HOST`, host defaulting to `https://rest.zuora.com`, missing value raises naming the variable), `streams()`, and unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping, OAuth authentication and every `BALT_ZUORA_*` environment variable, the `invoices` stream schema, and a usage example — verify: the README names each environment variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry lists the `invoices` stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and OAuth client-credentials token fetch (`POST <host>/oauth/token`, form-encoded, one token per `extract()` call) — verify with a test asserting the fake transport receives the token request with the configured credentials and the query request with `Authorization: Bearer <token>`
- [x] 2.2 Implement window-to-filter construction (`filter[]=updateddate.GE:<start>&filter[]=updateddate.LT:<end>`, `sort[]=updateddate.ASC`, `invoice.fields[]` = declared projection, `pageSize=99`, query strings via `urlencode(..., doseq=True)`) plus the client-side exact `[start, end)` re-filter on parsed `updatedDate` and spec-driven parsing (missing declared field raises before any batch, undeclared/custom fields dropped) — verify with tests: half-open filtering at both boundaries, repeated `filter[]` params encoded correctly, declared-missing-field raises with zero batches, custom tenant fields absent from output
- [x] 2.3 Implement `nextPage` → `cursor` pagination until absent, stable ordering (`updatedDate` asc, id tie-break), and 10,000-row batching — verify with a test: a multi-page fake response emits all invoices once, in declared order, schema equal to `spec.schema`

## 3. Error handling

- [x] 3.1 Raise actionable errors for failed token fetch (naming the auth endpoint), 401/403 on the query (status, endpoint, Zuora response reasons), other non-2xx, transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_zuora_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(ZuoraConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case (`"data": []`) — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: a custom field added to the response leaves the stream unchanged, and a declared field missing from the response raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## 6. Settings class and API surfaces (revision 2026-12-26)

- [x] 6.1 Map environment configuration to a `pydantic-settings` `BaseSettings` class (`ZuoraSettings`: `client_id` ↔ `BALT_ZUORA_CLIENT_ID`, `client_secret` ↔ `BALT_ZUORA_CLIENT_SECRET`, `host` ↔ `BALT_ZUORA_HOST` with default `https://rest.zuora.com`, every field carrying a description naming its variable) loadable directly from the environment via `ZuoraSettings()`; config resolution composes it with constructor overrides — an explicit constructor argument still wins over the environment, and missing configuration still raises naming the `BALT_...` variable — verify: a new test constructs the settings class directly from env without the connector, and every existing task 1.2 config-resolution test still passes unchanged
- [x] 6.2 Surface the operator-facing configuration in `README.md`: an `## Environment variables` table (variable, purpose, required, constructor override) and an `## API reference` section linking the official API reference `https://developer.zuora.com/v1-api-reference/api` and the machine-readable OpenAPI schema `https://developer.zuora.com/_bundle/v1-api-reference/api.json` — verify: the table names every `BALT_ZUORA_*` variable and both links render next to the endpoint they document

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/zuora-billing/spec.md`.
