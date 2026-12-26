# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/linkedin_ads/` with the required
      layout — `__init__.py` (public re-exports only), `schemas.py`,
      `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the
      module-level fixed `pa.Schema`/`StreamSpec` for `campaigns` and
      `creatives` (`date` date32, `partition_by=("date",)`, default
      `overwrite_partition`) and `connector.py` holds `LinkedInAdsConnector`
      plus its stream-binding dataclass (spec + analytics pivot) with a
      module docstring documenting the endpoint, auth, and env vars —
      verify all five files exist, `python -c "from
      balt.connectors.linkedin_ads import LinkedInAdsConnector"` succeeds,
      and `StreamSpec` construction rejects a schema whose partition column
      is missing
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`LinkedInAdsSettings`: `access_token` ↔
      `BALT_LINKEDIN_ADS_ACCESS_TOKEN`, `account_urn` ↔
      `BALT_LINKEDIN_ADS_ACCOUNT_URN` (validated
      `urn:li:sponsoredAccount:<id>` shape), `api_version` ↔
      `BALT_LINKEDIN_ADS_API_VERSION` defaulting to `202601`, every field
      description naming its variable) and implement config resolution
      (constructor overrides settings, missing/invalid value raises naming
      the `BALT_...` variable), `streams()`, and unknown-stream lookup —
      verify with tests: settings construct directly from env, env used when
      constructor omits, constructor overrides env, missing config names the
      variable, malformed URN names the variable, version defaults when
      unset, unknown stream lists declared names

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and request construction per design.md
      Decisions 3–4: `GET https://api.linkedin.com/rest/adAnalytics` with
      `q=analytics`, stream-resolved `pivot` (`CAMPAIGN`/`CREATIVE`),
      `timeGranularity=DAILY`, `dateRange` built from `window.start`/`end`
      dates only (never wall clock, `urllib.parse.urlencode`-encoded),
      `accounts=List(<configured URN>)`, `fields` mirroring the declared
      schema, and headers `Authorization: Bearer`, `LinkedIn-Version`,
      `X-Restli-Protocol-Version: 2.0.0` — verify with tests: the fake
      transport receives the expected URL, encoded `dateRange`, headers, and
      window-derived bounds; each stream's URL carries its own `pivot` and
      `fields`; a historical window's query ignores the current date
- [ ] 2.2 Implement client-side exact `[start, end)` filtering on each
      element's day (inclusive API bounds may return the boundary day; keep
      only rows whose `dateRange.start`'s UTC midnight is inside the window),
      the 15,000-element cap check raising with zero batches and naming the
      remedy, no synthesis of absent days, spec-driven parsing (declared
      field missing raises before any batch; undeclared fields dropped;
      `pivotValues` joined to the `pivot_values` string), and 10,000-row
      batching after a stable (`date`, `pivot_values`) sort — verify with
      tests: boundary days kept/dropped per the half-open rule, a
      cap-length response raises with zero batches, an inactive day produces
      no row, deterministic ordering under shuffled elements, batching at
      `_BATCH_ROWS = 2`

## 3. Error handling

- [ ] 3.1 Raise actionable chained errors for non-2xx responses (401
      invalid/expired token, 429 rate limited) including status and the
      parsed `message`, and for malformed JSON / a 200 body without an
      `elements` array — verify with tests: each failure mode raises the
      expected error type and message, and no batch is emitted from a failed
      request

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_linkedin_ads_connector.py` with sanitized inline
      JSON fixtures and a fake transport covering the populated-window case
      via `assert_connector_contract(LinkedInAdsConnector(...), window)` —
      verify: the contract test passes and returns the expected row counts
      per stream
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema`
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order
- [ ] 4.4 Cover error handling — verify: a 401 response and a malformed
      payload both raise and emit zero batches
- [ ] 4.5 Cover schema drift: an undeclared field added to a response
      element leaves the stream unchanged, and a declared field missing
      from an element raises with zero batches emitted — verify: both drift
      tests pass

## 5. Contract gate and docs

- [ ] 5.1 Register a `LinkedInAdsConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the transport
      seam with a populated fake for the canonical window — verify the gate
      collects `LinkedInAdsConnector` and its canonical-window contract
      passes
- [ ] 5.2 Write `src/balt/connectors/linkedin_ads/README.md` documenting
      the Ad Analytics finder and window mapping (inclusive `dateRange`
      plus exact client-side `[start, end)` filter, daily grain, absent days
      produce no rows), the no-pagination/15,000-element cap behavior,
      authentication and every `BALT_LINKEDIN_ADS_*` environment variable in
      an `## Environment variables` table (variable, purpose, required,
      constructor override), the `campaigns` and `creatives` stream schemas,
      URN-only identity (names join downstream), an `## API reference`
      section linking the LinkedIn Ads Reporting and Marketing Versioning
      docs, and a usage example showing `extract()` called with an
      `ExtractWindow`; seed `CHANGELOG.md` with the initial revision entry —
      verify the README's usage snippet imports names that exist and names
      the env vars implemented in task 1.2

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
