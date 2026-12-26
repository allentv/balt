# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/facebook_ads/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for `campaigns` and `ads` (tz="UTC" `date_start`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `FacebookAdsConnector` plus its stream-binding dataclass (spec + insight level) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.facebook_ads import FacebookAdsConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [x] 1.2 Map environment configuration to a `pydantic-settings` `BaseSettings` class (`FacebookAdsSettings`: `access_token` ↔ `BALT_FACEBOOK_ACCESS_TOKEN`, `ad_account_id` ↔ `BALT_FACEBOOK_AD_ACCOUNT_ID`, every field carrying a description naming its variable) and implement config resolution (constructor arguments override the settings, missing value raises naming the `BALT_...` variable, account id normalized without the `act_` prefix), `streams()`, and unknown-stream lookup — verify with tests: settings construct directly from env, env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the insights endpoint and window mapping (inclusive `time_ranges` plus exact client-side `[start, end)` filter on daily rows, account time-zone caveat, sub-day window semantics), authentication (`Authorization: Bearer`) and every `BALT_FACEBOOK_*` environment variable in an `## Environment variables` table (variable, purpose, required, constructor override), the `campaigns` and `ads` stream schemas, an `## API reference` section linking `https://developers.facebook.com/docs/marketing-api/insights/` and `https://developers.facebook.com/docs/graph-api/changelog/` (verify the exact docs URLs resolve), and a usage example showing `extract()` called with an `ExtractWindow` — verify: the table names each environment variable handled in task 1.2 and both links render next to the endpoint they document
- [x] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, streams, and layout introduced by this change) — verify: the changelog exists and its first entry describes the `campaigns` and `ads` insight streams

## 2. Windowed extraction

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET https://graph.facebook.com/v<version>/act_<account>/insights` with `level`, `time_ranges=[{"since", "until"}]` derived from the window, `time_increment=1`, `fields` = declared projection, `limit`, Bearer auth) — verify with a test asserting the fake transport receives the expected URL, Authorization header, level, and window-derived time range
- [x] 2.2 Implement client-side exact `[start, end)` filter on parsed `date_start` (inclusive API bounds may return the end day; keep only rows whose date's UTC midnight is inside the window), `paging.next` pagination until absent (failure on a later page raises with zero batches), spec-driven parsing (missing declared field raises before any batch, undeclared fields such as `actions` dropped, string metrics converted to declared types), and 10,000-row batching after a stable (`date_start`, entity id) sort — verify with tests: boundary days kept/dropped per the half-open rule, multi-page window emits every row once, sub-day window yields no synthesized partial row, declared-missing-field raises with zero batches
- [x] 2.3 Keep the two stream bindings (`campaigns` → `level=campaign`, `ads` → `level=ad`) with their own declared field lists per stream — verify with a test: each stream's request carries its own `level` and `fields`, and each emitted batch's schema equals that stream's `spec.schema`

## 3. Error handling

- [x] 3.1 Raise actionable errors for Graph `error` objects (including `OAuthException` code 190 and permission errors) with type/code/message, HTTP-level failures (status, endpoint, body snippet), and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [x] 4.1 Add `tests/test_facebook_ads_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(FacebookAdsConnector(...), window)` — verify: the contract test passes and returns the expected row counts per stream
- [x] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [x] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [x] 4.4 Cover schema drift: an undeclared field added to a response row leaves the stream unchanged, and a declared field missing from a row raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes with no new findings
- [x] 5.2 `pyrefly check src tests` passes with no new findings
- [x] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/facebook-ads/spec.md`.
