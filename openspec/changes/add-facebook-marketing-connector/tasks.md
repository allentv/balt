# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/facebook_marketing/` with the required
      layout — `__init__.py` (public re-exports only), `schemas.py`,
      `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the
      module-level fixed `pa.Schema`/`StreamSpec` for `custom_audiences`,
      `ad_sets`, and `creatives` (tz-aware UTC `created_at`, derived
      `event_date` date32, `partition_by=("event_date",)`, default
      `overwrite_partition`) and `connector.py` holds
      `FacebookMarketingConnector` plus its stream-binding dataclass (spec +
      edge + creation field) with a module docstring documenting the edges,
      auth, and env vars — verify all five files exist, `python -c "from
      balt.connectors.facebook_marketing import FacebookMarketingConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`FacebookMarketingSettings`: `access_token` ↔
      `BALT_FACEBOOK_MARKETING_ACCESS_TOKEN`, `ad_account_id` ↔
      `BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID`, every field description
      naming its variable) and implement config resolution (constructor
      overrides settings, missing value raises naming the `BALT_...`
      variable, account id normalized without the `act_` prefix), the pinned
      Graph version path building, `streams()`, and unknown-stream lookup —
      verify with tests: settings construct directly from env, env used when
      constructor omits, constructor overrides env, missing config names the
      variable, `act_`-prefixed and bare account ids resolve to the same
      edge path, unknown stream lists declared names, and no test or default
      collides with the archived connector's `BALT_FACEBOOK_*` variables

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and the three edge requests per design.md
      Decision 3: `GET /v27.0/act_<id>/customaudiences` (fields incl.
      `time_created`), `GET /v27.0/act_<id>/adsets` (fields incl.
      `created_time`), `GET /v27.0/act_<id>/ads` with
      `creative{id,name,status,title,body,object_type}` expansion (fields
      incl. `id`, `created_time`), each with explicit `fields`, `limit`,
      and `Authorization: Bearer` — verify with tests: the fake transport
      receives the expected URL and `fields` per stream, and the insights
      edge is never called
- [ ] 2.2 Implement cursor pagination (`paging.next` until absent) and the
      exact client-side `[start, end)` filter on each row's creation
      timestamp (`start <= t < end`; epoch-seconds `time_created` and ISO
      `created_time` both parsed to tz-aware UTC), creative rows keyed on
      the owning ad's `created_time` — verify with tests: boundary
      instants kept/dropped (equal to `start` kept, equal to `end`
      dropped), multi-page scans emit every matching object exactly once,
      a failure on a later page raises with zero batches, a historical
      window is independent of current time
- [ ] 2.3 Implement spec-driven parsing (declared field missing raises
      naming stream and field before any batch; undeclared fields dropped;
      timestamps converted to the declared UTC type), sorting by
      (`event_date`, entity id), and 10,000-row batching — verify with
      tests: string-encoded spend-style fields convert per the schema,
      deterministic ordering under shuffled pages, batching at
      `_BATCH_ROWS = 2`

## 3. Error handling

- [ ] 3.1 Raise actionable errors for Graph `error` objects (including
      `OAuthException` code 190 and permission errors) with type/code/
      message, HTTP-level failures (status, endpoint, body snippet), and
      malformed JSON / a body without a `data` array — verify with tests:
      each failure mode raises the expected error type and message, and no
      batch is emitted from a failed page

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_facebook_marketing_connector.py` with sanitized
      inline JSON fixtures and a fake transport covering the populated-window
      case via
      `assert_connector_contract(FacebookMarketingConnector(...), window)`
      — verify: the contract test passes and returns the expected row counts
      per stream
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema`
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order
- [ ] 4.4 Cover error handling — verify: an `OAuthException` 190 response
      and a malformed payload both raise and emit zero batches
- [ ] 4.5 Cover schema drift: an undeclared field added to a response row
      leaves the stream unchanged, and a declared field missing from a row
      raises with zero batches emitted — verify: both drift tests pass

## 5. Contract gate and docs

- [ ] 5.1 Register a `FacebookMarketingConnector` factory in `_FACTORIES`
      of `tests/test_connector_contract_gate.py`, monkeypatching the
      transport seam with a populated fake for the canonical window — verify
      the gate collects `FacebookMarketingConnector` and its
      canonical-window contract passes
- [ ] 5.2 Write `src/balt/connectors/facebook_marketing/README.md`
      documenting the three edges and window mapping (creation-time anchor,
      exact client-side `[start, end)` filter, full-scan pagination,
      creative rows keyed on the owning ad, edits do not move objects
      between windows), the explicit boundary with the `facebook_ads`
      connector (insights vs object metadata, distinct env vars),
      authentication and every `BALT_FACEBOOK_MARKETING_*` environment
      variable in an `## Environment variables` table (variable, purpose,
      required, constructor override), the three stream schemas, an `## API
      reference` section linking the custom audiences, ad sets, Ad, Ad
      Creative, and Graph changelog docs, and a usage example showing
      `extract()` called with an `ExtractWindow`; seed `CHANGELOG.md` with
      the initial revision entry — verify the README's usage snippet imports
      names that exist and names the env vars implemented in task 1.2

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
