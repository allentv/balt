# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/google_ads/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `campaigns` (tz="UTC" `segments_date`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `GoogleAdsConnector` plus its config dataclass with a module docstring documenting the endpoint, headers, and env vars — verify all five files exist, `python -c "from balt.connectors.google_ads import GoogleAdsConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Map environment configuration to a `pydantic-settings` `BaseSettings` class (`GoogleAdsSettings`: `access_token` ↔ `BALT_GOOGLE_ADS_ACCESS_TOKEN`, `customer_id` ↔ `BALT_GOOGLE_ADS_CUSTOMER_ID`, `login_customer_id` ↔ optional `BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID`, every field carrying a description naming its variable) and implement config resolution (constructor arguments override the settings, missing required value raises naming the `BALT_...` variable), plus `streams()` and unknown-stream lookup — verify with tests: settings construct directly from env, env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the `searchStream` endpoint and window mapping (inclusive GAQL date bounds plus exact client-side `[start, end)` filter, account time-zone caveat), authentication headers (`Authorization: Bearer`, optional `login-customer-id` — note in the README that developer tokens were sunset 2026-09-09 and are neither required nor sent) and every `BALT_GOOGLE_ADS_*` environment variable in an `## Environment variables` table (variable, purpose, required, constructor override), the `campaigns` stream schema, an `## API reference` section linking `https://developers.google.com/google-ads/api/rest/auth` and the v26 discovery document `https://googleads.googleapis.com/$discovery/rest?version=v26`, and a usage example showing `extract()` called with an `ExtractWindow` — verify: the table names each environment variable handled in task 1.2 and the links render next to the endpoint they document
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream, and layout introduced by this change) — verify: the changelog exists and its first entry describes the `campaigns` daily statistics stream

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and authenticated request construction (`POST https://googleads.googleapis.com/v26/customers/<customer_id>/googleAds:searchStream`, `Authorization: Bearer`, `login-customer-id` only when configured (no developer-token header — sunset 2026-09-09), JSON body `{"query": ...}`) — verify with a test asserting the fake transport receives the expected URL, headers, and query body
- [x] 2.2 Implement window-to-GAQL translation (`WHERE segments.date >= '<start-date>' AND segments.date <= '<end-date>' ORDER BY segments.date ASC, campaign.id ASC`, derived solely from `ExtractWindow`), client-side exact `[start, end)` re-filter on parsed `segments_date` (keep midnight-of-start-day only when inside the window, drop the end day), spec-driven parsing (SELECT list mirrors the declared schema, missing declared field raises before any batch, undeclared fields never read, string metrics converted to int64), and 10,000-row batching after a stable sort — verify with tests: half-open filtering at both boundary days, historical window independent of now, declared-missing-field raises with zero batches, extra response fields absent from output
- [x] 2.3 Parse every result object in the streamed JSON array (single response, no `pageToken`) so windows spanning multiple result objects emit each row exactly once in (`segments_date`, `campaign_id`) order — verify with a test: a multi-object fake response emits all rows once, in declared order, schema equal to `spec.schema`

## 3. Error handling

- [x] 3.1 Raise actionable errors for 401/403 responses with the Google `error.message` (expired or missing token, inaccessible customer), other non-2xx responses (status, endpoint, message), GAQL query errors, transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed response

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_google_ads_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(GoogleAdsConnector(...), window)` — verify: the contract test passes and returns the expected row counts
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to a response row leaves the stream unchanged, and a declared field missing from a row raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/google-ads/spec.md`.
