# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create the folder `src/balt/connectors/bitly/` with the required
      layout — `__init__.py` (public re-exports only: `BitlyConnector` and
      the declared `StreamSpec`s), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed
      `pa.Schema`/`StreamSpec` constants for `clicks` (`day`
      timestamp us UTC, `clicks` int64, derived `event_date`,
      `partition_by=("event_date",)`, default `overwrite_partition`) and
      `links` (`id`, `link`, `long_url`, `title` nullable, `created_at`
      UTC, `archived` bool, `created_by` nullable, `tags`, derived
      `event_date`, same partitioning) — verify all five files exist,
      `python -c "from balt.connectors.bitly import BitlyConnector"` succeeds,
      and `StreamSpec` construction raises on non-UTC timestamps.
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`BitlySettings`, `env_prefix="BALT_BITLY_"`:
      `access_token` ↔ `BALT_BITLY_ACCESS_TOKEN`, `group_guid` ↔
      `BALT_BITLY_GROUP_GUID`, every field description naming its variable)
      and implement config resolution (constructor arguments override the
      settings, missing value raises naming the `BALT_...` variable),
      `streams()`, and unknown-stream lookup — verify with tests: settings
      construct directly from env, env used when constructor omits,
      constructor overrides env, missing config names the variable, unknown
      stream lists declared names.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and the clicks request construction per
      design.md Decision 3: `GET https://api-ssl.bitly.com/v4/groups/{group_guid}/clicks`
      with `unit=day`, `units = (until - since).days + 2`, `unit_reference`
      set from `window.end` URL-encoded (`+` → `%2B`, `:` → `%3A`), Bearer
      auth — verify with a test asserting the fake transport receives the
      expected URL with window-derived `unit_reference` (never a wall-clock
      value) and the guard `units`.
- [ ] 2.2 Implement clicks parsing: bucket day from the leading
      `YYYY-MM-DD` of each `ts` → UTC midnight, exact client-side
      `[start, end)` filter, malformed `ts` raising an actionable error
      before any batch, `count` → int64, rows sorted ascending by day,
      `from_pylist` slices of `_BATCH_ROWS = 10_000` — verify with tests:
      boundary days kept/dropped per the half-open rule, inclusive query
      bounds never leak the end day, sub-day window emits no synthesized
      row, malformed `ts` raises with zero batches, batching at
      `_BATCH_ROWS = 2`.
- [ ] 2.3 Implement the links extraction per design.md Decision 4:
      `GET /v4/groups/{group_guid}/bitlinks` with
      `created_after = floor(start) - 1` / `created_before = ceil(end) + 1`
      epoch-second guard bounds, exact client-side filter on parsed
      `created_at`, `size=100` pagination following
      `pagination.search_after` until absent (failure on a later page
      raises with zero batches), spec-driven projection (mandatory `id`,
      `link`, `long_url`, `created_at`, `archived` — missing raises naming
      stream and field; `title`/`created_by` absent → NULL; `tags` absent →
      `[]`; undeclared keys dropped), rows sorted by (`created_at`, `id`)
      — verify with tests: guard bounds derived from the window only,
      multi-page window emits every in-window link once, declared-missing
      field raises with zero batches, added response field leaves the
      stream unchanged.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for HTTP-level failures (status,
      endpoint, body snippet), Bitly error payloads (`message`/
      `description`, including HTTP 401 and plan-gate 402), and malformed
      JSON — verify with tests: each failure mode raises the expected error
      type and message, and no batch is emitted from a failed page.

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_bitly_connector.py` with sanitized inline JSON
      fixtures and a fake transport covering the populated-window case via
      `assert_connector_contract(BitlyConnector(...), window)` — verify the
      contract test passes for both streams.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema` for each stream.
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order.
- [ ] 4.4 Cover schema drift: an undeclared field added to a response row
      leaves the stream unchanged, and a declared field missing from a row
      raises with zero batches emitted — verify both drift tests pass.

## 5. Contract gate

- [ ] 5.1 Register a `BitlyConnector` factory (`_bitly_contract_case`) in
      `_FACTORIES` of `tests/test_connector_contract_gate.py`,
      monkeypatching the transport seam with populated fakes for both
      streams — verify the gate collects `BitlyConnector` and its
      canonical-window contract passes.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
