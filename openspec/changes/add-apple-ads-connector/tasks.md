# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/apple_ads/` with the required layout —
      `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed
      `pa.Schema`/`StreamSpec` for `campaigns` and `ad_groups`
      (`event_date` date32, `partition_by=("event_date",)`, default
      `overwrite_partition`, tz-aware UTC nowhere needed since rows key on a
      date) and `connector.py` holds `AppleAdsConnector` plus its
      stream-binding dataclass (spec + report endpoint) with a module
      docstring documenting the endpoints, auth, and env vars — verify all
      five files exist, `python -c "from balt.connectors.apple_ads import
      AppleAdsConnector"` succeeds, and `StreamSpec` construction rejects a
      schema whose partition column is missing
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`AppleAdsSettings`: `access_token` ↔
      `BALT_APPLE_ADS_ACCESS_TOKEN`, `ad_account_id` ↔
      `BALT_APPLE_ADS_AD_ACCOUNT_ID`, `time_zone` ↔
      `BALT_APPLE_ADS_TIME_ZONE` defaulting to `UTC` and accepting only
      `UTC`/`ORTZ`, every field description naming its variable) and
      implement config resolution (constructor overrides settings, missing
      value raises naming the `BALT_...` variable), `streams()`, and
      unknown-stream lookup — verify with tests: settings construct directly
      from env, env used when constructor omits, constructor overrides env,
      missing config names the variable, invalid time zone names the
      variable, unknown stream lists declared names

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and request construction per design.md
      Decisions 4–7: `POST https://api.ads.apple.com/v1/reports/apps/<endpoint>/query`
      with `Authorization: Bearer`, `X-AP-Context: adAccountId=<id>`,
      `timeRange {start, end, timeZone}` derived from `window.start`/`end`
      (dates from the window only, never wall clock), `DAILY` granularity
      chunked at 90-day spans, single-day chunks omitting `granularity` and
      reading `totalMetrics`, `fields` mirroring the declared schema,
      `pagination {offset, pageSize: 5000}` and `sorting` on the entity id —
      verify with tests: fake transport receives the expected URL, headers,
      and window-derived time range; a >90-day window splits into consecutive
      chunks with no duplicated or dropped rows; a single-day chunk carries
      no granularity
- [ ] 2.2 Implement the two-pass `ad_groups` flow per design.md Decision 5:
      enumerate campaign ids with the campaigns report for the same time
      range using `options.includeRows=["EMPTY_METRICS"]` (inactive campaigns
      included), then issue one `/apps/adgroups/query` per campaign id with
      the `campaignId` `EQUALS` filter per chunk and merge — verify with
      tests: an inactive campaign's ad groups are still extracted, the
      filter is carried on every ad groups request, and a failure in either
      pass raises with zero batches
- [ ] 2.3 Implement client-side exact `[start, end)` filtering on the
      flattened row's `event_date` (inclusive API bounds may return the
      boundary day; keep only rows whose date's UTC midnight is inside the
      window), pagination to the reported total, spec-driven parsing
      (declared field missing raises before any batch; undeclared fields
      dropped; `localSpend.amount` JSON string → `float64` beside its
      currency), and 10,000-row batching after a stable
      (`event_date`, entity id) sort — verify with tests: boundary days
      kept/dropped per the half-open rule, multi-chunk/multi-page windows
      emit every row once, sub-day window yields no synthesized partial row,
      string-encoded spend converts, deterministic ordering under shuffled
      pages, batching at `_BATCH_ROWS = 2`

## 3. Error handling

- [ ] 3.1 Raise actionable errors for the response `error` envelope and
      HTTP status (401 invalid token, 429 rate limited, 400 invalid input)
      including status, endpoint, and reported message, and for malformed
      JSON / a body missing the `result` envelope — verify with tests: each
      failure mode raises the expected error type and message, and no batch
      is emitted from a failed chunk

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_apple_ads_connector.py` with sanitized inline JSON
      fixtures and a fake transport covering the populated-window case via
      `assert_connector_contract(AppleAdsConnector(...), window)` — verify:
      the contract test passes and returns the expected row counts per
      stream
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema`
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order
- [ ] 4.4 Cover error handling — verify: a mid-extract chunk failure and a
      malformed payload both raise and emit zero batches
- [ ] 4.5 Cover schema drift: an undeclared field added to a response row
      leaves the stream unchanged, and a declared field missing from a row
      raises with zero batches emitted — verify: both drift tests pass

## 5. Contract gate and docs

- [ ] 5.1 Register an `AppleAdsConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the transport
      seam with a populated fake for the canonical window — verify the gate
      collects `AppleAdsConnector` and its canonical-window contract passes
- [ ] 5.2 Write `src/balt/connectors/apple_ads/README.md` documenting the
      report endpoints and window mapping (chunked `timeRange`, single-day
      no-granularity shape, exact client-side `[start, end)` filter, time
      zone caveat for `ORTZ`), authentication and every `BALT_APPLE_ADS_*`
      environment variable in an `## Environment variables` table (variable,
      purpose, required, constructor override), the `campaigns` and
      `ad_groups` stream schemas, the two-pass ad group flow, an `## API
      reference` section linking the Apple Ads Platform API report docs, and
      a usage example showing `extract()` called with an `ExtractWindow`;
      seed `CHANGELOG.md` with the initial revision entry — verify the
      README's usage snippet imports names that exist and names the env vars
      implemented in task 1.2

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
