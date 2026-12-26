# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/instagram/` with the required layout —
      `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level
      fixed `pa.Schema`/`StreamSpec` for `account_insights` (`metric`,
      `value`, `period_end`) and `media` (`id`, `caption`, `media_type`,
      `permalink`, `timestamp`) with tz-aware UTC window columns, derived
      `event_date` date32, `partition_by=("event_date",)`, default
      `overwrite_partition`, and `connector.py` holds `InstagramConnector`
      plus its stream-binding dataclass (spec + edge + key field) with a
      module docstring documenting the edges, auth, and env vars — verify
      all five files exist, `python -c "from balt.connectors.instagram import
      InstagramConnector"` succeeds, and `StreamSpec` construction raises on
      non-UTC timestamps
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`InstagramSettings`: `access_token` ↔
      `BALT_INSTAGRAM_ACCESS_TOKEN`, `account_id` ↔
      `BALT_INSTAGRAM_ACCOUNT_ID`, every field description naming its
      variable) and implement config resolution (constructor overrides
      settings, missing value raises naming the `BALT_...` variable), the
      pinned Graph version (`v27.0`) path building, `streams()`, and
      unknown-stream lookup — verify with tests: settings construct directly
      from env, env used when constructor omits, constructor overrides env,
      missing config names the variable, unknown stream lists declared names

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and the `account_insights` request per
      design.md Decisions 3–4: `GET /v27.0/<account_id>/insights` with
      `period=day`, `metric_type=time_series`, the fixed metric list
      (`reach`, `viewers`, `active_follower_count`), `since`/`until` as
      integer Unix timestamps derived from `window.start`/`end` (never wall
      clock), and `Authorization: Bearer` — verify with tests: the fake
      transport receives the expected URL, metrics, period, metric_type, and
      window-derived `since`/`until`; a historical window's query carries
      historical timestamps
- [ ] 2.2 Implement long-format reshaping per design.md Decision 5: one row
      per (`name`, `values[].value`, `values[].end_time`) in tz-aware UTC,
      exact client-side `[start, end)` filter on `period_end` (inclusive API
      bounds re-checked), a metric absent from `data` or with an empty
      `values` array yielding zero rows without raising, an entry missing
      `value`/`end_time` or a `data` entry missing `values` raising naming
      stream and field with zero batches, undeclared metric names dropped —
      verify with tests: boundary values kept/dropped per the half-open
      rule, empty `data` and per-metric absence both succeed with zero
      rows, malformed entry raises with zero batches, cross-day reshaping
      emits one row per metric per period
- [ ] 2.3 Implement the `media` request and scan per design.md Decision 3:
      `GET /v27.0/<account_id>/media` with
      `fields=id,caption,media_type,permalink,timestamp`, window-derived
      `since`/`until`, `limit`, `paging.next` followed until absent, exact
      client-side `[start, end)` filter on `timestamp`, spec-driven parsing
      (declared field missing raises before any batch; `caption`/`permalink`
      nulls preserved; `like_count`/`media_url` never read), sorting by
      (`timestamp`, id) — verify with tests: boundary timestamps kept/
      dropped, multi-page scans emit every matching post once, a failure on
      a later page raises with zero batches, null caption emits NULL
- [ ] 2.4 Implement deterministic ordering and 10,000-row batching for both
      streams (`period_end`/`metric` and `timestamp`/`id` sorts) — verify
      with tests: identical batches under shuffled response order and
      batching at `_BATCH_ROWS = 2`

## 3. Error handling

- [ ] 3.1 Raise actionable errors for Graph `error` objects (including
      `OAuthException` code 190, permission errors, and unsupported-metric
      errors) with type/code/message, HTTP-level failures (status, endpoint,
      body snippet), and malformed JSON / a body without a `data` array —
      verify with tests: each failure mode raises the expected error type
      and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_instagram_connector.py` with sanitized inline
      JSON fixtures and a fake transport covering the populated-window case
      via `assert_connector_contract(InstagramConnector(...), window)` —
      verify: the contract test passes and returns the expected row counts
      per stream
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema` for both an empty `data` array and
      a media edge with no posts in range
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order
- [ ] 4.4 Cover error handling — verify: an `OAuthException` 190 response
      and a malformed payload both raise and emit zero batches
- [ ] 4.5 Cover schema drift: an undeclared field added to a response row
      leaves the stream unchanged, and a declared field missing from a
      returned row raises with zero batches emitted — verify: both drift
      tests pass

## 5. Contract gate and docs

- [ ] 5.1 Register an `InstagramConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the transport
      seam with a populated fake for the canonical window — verify the gate
      collects `InstagramConnector` and its canonical-window contract
      passes
- [ ] 5.2 Write `src/balt/connectors/instagram/README.md` documenting the
      two edges and window mapping (inclusive `since`/`until` plus exact
      client-side `[start, end)` filter, period-close anchoring of insight
      rows with an account-time-zone example, long-format insight rows,
      empty-data-set semantics), metric availability caveats (≥100
      followers, `active_follower_count` from 2026-07-07, 48-hour delay,
      `viewers` 200-day retention) and the 10,000-media edge cap,
      authentication (`instagram_basic` + `instagram_manage_insights`) and
      every `BALT_INSTAGRAM_*` environment variable in an `##
      Environment variables` table (variable, purpose, required, constructor
      override), the `account_insights` and `media` stream schemas, an `##
      API reference` section linking the Instagram account insights and
      media reference docs, and a usage example showing `extract()` called
      with an `ExtractWindow`; seed `CHANGELOG.md` with the initial
      revision entry — verify the README's usage snippet imports names that
      exist and names the env vars implemented in task 1.2

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
