# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/x_ads/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `campaigns` and `promoted_tweets` (tz="UTC" `bucket_start`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `XAdsConnector` plus its stream-binding dataclass (spec + entity type) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.x_ads import XAdsConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Map environment configuration to a `pydantic-settings` `BaseSettings` class (`XAdsSettings`: `access_token` ↔ `BALT_X_ADS_ACCESS_TOKEN`, `account_id` ↔ `BALT_X_ADS_ACCOUNT_ID`, every field carrying a description naming its variable) and implement config resolution (constructor arguments override the settings, missing value raises naming the `BALT_...` variable), `streams()` (`campaigns` → `entity=CAMPAIGN`, `promoted_tweets` → `entity=PROMOTED_TWEET`), and unknown-stream lookup — verify with tests: settings construct directly from env, env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the synchronous analytics endpoint and window mapping (whole-hour `start_time`/`end_time` with exclusive end, exact client-side `[start, end)` bucket filter, 7-day split, `active_entities` discovery, `granularity=HOUR` choice), authentication (`Authorization: Bearer`) and every `BALT_X_ADS_*` environment variable in an `## Environment variables` table (variable, purpose, required, constructor override), the `campaigns` and `promoted_tweets` stream schemas, an `## API reference` section linking `https://docs.x.com/x-ads-api/analytics` and `https://docs.x.com/x-ads-api` (verify the exact docs URLs resolve), and a usage example showing `extract()` called with an `ExtractWindow` — verify: the table names each environment variable handled in task 1.2 and both links render next to the endpoint they document
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, streams, and layout introduced by this change) — verify: the changelog exists and its first entry describes the `campaigns` and `promoted_tweets` streams

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction for both endpoints (`GET https://ads-api.x.com/12/stats/accounts/<account_id>` with `entity`, `entity_ids`, `start_time`, `end_time`, `granularity=HOUR`, `metric_groups=ENGAGEMENT,BILLING`, `placement=ALL_ON_TWITTER`; `GET .../active_entities` for discovery; Bearer auth) — verify with a test asserting the fake transport receives the expected URLs, Authorization header, and window-derived parameters
- [x] 2.2 Implement window handling: floor/ceil to whole hours purely from `ExtractWindow`, split windows longer than 7 days into consecutive tiling sub-windows, exact client-side `[start, end)` re-filter on parsed bucket starts (keep `start <= bucket < end`), and `active_entities` discovery with sorted ids chunked at 20 per stats request (empty discovery → valid zero-row stream) — verify with tests: boundary buckets kept/dropped per the half-open rule, a 45-day window tiles exactly with every bucket emitted once, discovery chunking never exceeds 20 ids, empty discovery yields zero batches with `spec.schema`
- [x] 2.3 Implement spec-driven parsing of the `data[].id_data[].metrics` arrays: bucket timestamps computed from each sub-window's `start_time`, declared metric key missing raises before any batch, null metric values emit NULL, array length mismatched to the requested buckets raises as misaligned, undeclared metrics dropped, rows sorted (`entity_id`, `bucket_start`) and batched at 10,000 — verify with tests: string metrics convert to declared int64, misaligned array raises with zero batches, extra response fields absent from output

## 3. Error handling

- [x] 3.1 Raise actionable errors for the endpoint's `errors` array (including authentication failures) with reported messages, 429 with `x-rate-limit-reset`, 503 with `retry-after`, other non-2xx (status, endpoint, body snippet), transport failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed request

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_x_ads_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(XAdsConnector(...), window)` — verify: the contract test passes and returns the expected row counts per stream
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared metric added to a response leaves the stream unchanged, and a declared metric missing from the response raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/x-ads/spec.md`.
