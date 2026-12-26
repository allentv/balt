# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/hubspot/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for the single `contacts` stream (tz="UTC" `created_date`/`last_modified_date`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `HubSpotConnector` with a module docstring documenting the endpoint, auth, and env var — verify all five files exist, `python -c "from balt.connectors.hubspot import HubSpotConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `token` overrides `BALT_HUBSPOT_PRIVATE_APP_TOKEN` via the `HubSpotSettings` `BaseSettings` class whose field description names the variable, missing value raises naming the variable), `streams()` returning the single `contacts` spec, and unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the `BALT_...` variable, unknown stream lists `contacts`
- [x] 1.3 Write `README.md` documenting the search endpoint and window mapping (epoch-ms `GTE`/`LT` filters plus exact client-side boundaries), authentication with a private app token and its required `crm.objects.contacts.read` scope, an `## Environment variables` table (variable, purpose, required, constructor override) naming `BALT_HUBSPOT_PRIVATE_APP_TOKEN`, the single `contacts` stream schema, a usage example with `ExtractWindow`, and an `## API reference` section linking `https://developers.hubspot.com/docs/api-reference/latest/crm/objects/contacts/guide` and `https://developers.hubspot.com/docs/api-reference/latest/crm/search-the-crm` — verify: the README names the environment variable handled in task 1.2 and both doc links render next to the endpoint they document
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry describes the contact record stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`POST https://api.hubspot.com/crm/objects/2026-09/contacts/search` with `Authorization: Bearer <token>`, a body carrying the `lastmodifieddate` `GTE`/`LT` filter group in epoch milliseconds, ascending `lastmodifieddate` sort, `limit: 200`, requested `properties`, and the `after` cursor) — verify with a test asserting the fake transport receives the expected URL, Authorization header, filter values (floored start, ceiled end in ms), sort, and cursor
- [x] 2.2 Implement cursor pagination until `paging.next.after` is absent, client-side exact `[start, end)` filter on parsed timestamps (keep `== start`, drop `== end`), spec-driven parsing (declared properties requested; missing declared property from every record raises before any batch; undeclared fields dropped), dedupe by record id, ascending (`lastmodifieddate`, `id`) ordering, and batches of 10,000 — verify with tests: boundary records kept/dropped, multi-page window follows cursors and emits all records, a record repeated across a page boundary is emitted once, declared-missing-property raises with zero batches, a >10,000-row window flushes multiple batches
- [x] 2.3 Implement 10,000-cap window bisection: inspect `total`, split an at-cap window at its integer-millisecond midpoint into half-open sub-windows, recurse until every sub-query is under the cap, and raise an actionable error when a still-capped window can no longer shrink — verify with tests: a window reported at the cap is split and all records emitted exactly once, and an unsplittable capped window raises naming the cap

## 3. Error handling

- [x] 3.1 Raise actionable errors for HubSpot failures (401 rejected token, 400 validation messages including `status`/`message`/`correlationId`, 429 rate limiting) and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_hubspot_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(HubSpotConnector(...), window)` — verify: the contract test passes and returns the expected row count for the `contacts` stream
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared property added to a record payload leaves the stream unchanged, and a declared property missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/hubspot/spec.md`.
