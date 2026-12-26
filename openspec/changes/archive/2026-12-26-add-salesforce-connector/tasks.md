# Tasks

## 1. Scaffold and stream declarations

- [x] 1.1 Create the folder `src/balt/connectors/salesforce/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for one stream per configured sObject (tz="UTC" `created_date`/`last_modified_date`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `SalesforceConnector` plus its stream-binding dataclass (spec + object name) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.salesforce import SalesforceConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Implement config resolution (constructor `instance_url`/`access_token` override `BALT_SALESFORCE_INSTANCE_URL`/`BALT_SALESFORCE_ACCESS_TOKEN` via the `SalesforceSettings` `BaseSettings` class whose field descriptions name each variable, missing value raises naming the variable), the `objects={"<stream>": "<sObject>"}` binding, `streams()`, SOQL identifier validation for object names, and unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the `BALT_...` variable, an invalid object name raises before any request, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the endpoint and window mapping (including second-precision literal flooring/ceiling and exact client-side boundaries), authentication, the external-OAuth note, an `## Environment variables` table (variable, purpose, required, constructor override) naming every `BALT_SALESFORCE_*` variable, the stream-to-object binding and stream schema, a usage example with `ExtractWindow`, and an `## API reference` section linking `https://developer.salesforce.com/docs/platform/api-rest/guide/resources-query.html` and `https://developer.salesforce.com/docs/platform/api-rest/guide/resources-query-more-results.html` — verify: the README names both environment variables handled in task 1.2 and both doc links render next to the endpoint they document
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, API version pin, stream binding, and layout introduced by this change) — verify: the changelog exists and its first entry describes the per-object record streams

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET {instance_url}/services/data/v68.0/query` with URL-encoded SOQL: `WHERE <date_field> >= floor(start) AND <date_field> < ceil(end)` formatted as `YYYY-MM-DDThh:mm:ssZ`, `ORDER BY <date_field> ASC, Id ASC`; Bearer auth) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and window literals (floored start, ceiled end)
- [x] 2.2 Implement query-locator pagination (`nextRecordsUrl` followed until `done: true`), client-side exact `[start, end)` filter on parsed timestamps (keep `== start`, drop `== end`), spec-driven parsing (SELECT list built from declared columns; missing declared field raises before any batch; undeclared fields such as custom fields and `attributes` dropped), and ordered emission into batches of 10,000 — verify with tests: boundary records at `start`/`end` kept/dropped, multi-locator window emits all records, declared-missing-field raises with zero batches, a >10,000-row window flushes multiple batches
- [x] 2.3 Derive `event_date` from the configured date field (`LastModifiedDate` by default, `CreatedDate` when selected) with microsecond precision — verify with a test: a `LastModifiedDate` of `2026-05-04T10:11:12.123456Z` round-trips to the exact UTC timestamp and the correct `event_date` in the emitted batch

## 3. Error handling

- [x] 3.1 Raise actionable errors for Salesforce error bodies (including `INVALID_SESSION_ID`, `MALFORMED_QUERY`, `INVALID_TYPE`, `INVALID_FIELD`, `REQUEST_LIMIT_EXCEEDED`) with the reported `errorCode` and `message`, HTTP-level failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_salesforce_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(SalesforceConnector(...), window)` — verify: the contract test passes and returns the expected row counts per configured stream
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to a record payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/salesforce/spec.md`.
