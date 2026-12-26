# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/statsig/` with `__init__.py`
      re-exporting `StatsigConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite/auth0/cursor connector layout — verify the
      package imports (`python -c "from balt.connectors.statsig import
      StatsigConnector"`).
- [ ] 1.2 Declare `GATES_SPEC`, `CONFIGS_SPEC`, and `AUDIT_LOGS_SPEC` in
      `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `created_time`/`last_modified_time`/
      `event_time`, derived `event_date` in `partition_by` for all three
      streams, `primary_key` on `id`, JSON columns — `tags`, `rules`,
      `default_value`, `changes`, `target_app_ids` — as canonical-JSON
      string columns) — verify with tests that
      `StatsigConnector(...).streams()` returns exactly those three specs
      and that a schema violating the UTC/partition rules is rejected at
      construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the request layer per design.md
      Decisions 3 and 8–9: `StatsigSettings` (`pydantic-settings`;
      `api_key` ↔ `BALT_STATSIG_API_KEY`, field description naming the
      variable), constructor-first precedence, `STATSIG-API-KEY` and
      `STATSIG-API-VERSION: 20240601` headers on every request, stdlib
      `urllib` behind the injectable `transport=` seam, and chained error
      translation (non-2xx → error with status + response `message`;
      401 → Console-API-key cause; 403 → missing role scope; 429 →
      response message with no in-process retry; connection failures →
      `ConnectionError` preserving the original; wrong-shape bodies →
      `ValueError` naming the endpoint) — verify with tests: env-only
      resolution, constructor overrides env, missing config names
      `BALT_STATSIG_API_KEY`, both headers present, 401/429 wording,
      unreachable host preserves the original failure.
- [ ] 2.2 Implement the `gates` and `configs` extracts per design.md
      Decisions 4 and 6: `GET /console/v1/gates` with
      `includeArchived=true` and `GET /console/v1/dynamic_configs`
      (no `includeArchived` — undocumented there), both with
      explicit `limit=10`/`page` from 1, termination on null/absent
      `pagination.nextPage` or empty `data`, client-side exact
      `[start, end)` filter on the effective change time
      (`lastModifiedTime ?? createdTime`, epoch ms), projection onto
      declared columns only, canonical JSON for `tags`/`rules`/
      `default_value`, final sort by `id` — verify with tests:
      never-modified record falls back to `createdTime`, record modified
      outside the window excluded, boundary records kept/dropped,
      multi-page termination in both modes, request construction for
      each endpoint (headers, `includeArchived` only on gates),
      batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Implement the `audit_logs` extract per design.md Decision 4:
      `GET /console/v1/audit_logs` with `startDate`/`endDate`
      (YYYY-MM-DD of `window.start`/`window.end`, never omitted),
      `limit=10`/`page` paging until `nextPage` is null/absent or `data`
      is empty, `event_time` reconstructed from `date` + `time` parsed
      as UTC, exact client-side half-open re-check on `event_time`,
      projection onto declared columns (`changes`, `tags`,
      `target_app_ids` as canonical JSON), final sort by
      `(event_time, id)` — verify with tests: date-bound construction,
      inclusive server date range corrected client-side (entry at
      `end` dropped, at `start` kept), unparsable/missing `date` or
      `time` excludes the record, multi-page termination.
- [ ] 2.4 Write `tests/test_statsig_connector.py` with a canned
      transport covering the five required cases (populated window for
      all three streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 429 / malformed body, schema drift: an extra source field
      leaves the stream unchanged and a declared column missing from
      every record raises naming stream/column with zero batches) plus
      the request-construction and pagination cases from tasks 2.2–2.3
      — verify `pytest tests/test_statsig_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `StatsigConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting
      `BALT_STATSIG_API_KEY` and monkeypatching the transport seam with
      populated fakes for all three streams — verify the gate collects
      `StatsigConnector` and its canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/statsig/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the
      `BALT_STATSIG_API_KEY` variable and the Console-API-key
      prerequisite — client/server keys cannot call this API; the three
      streams with their window fields and declared columns; the
      effective-change-time rule and the UTC `date`+`time` assumption;
      page-limit/429 no-retry posture; a usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial revision
      entry — verify the README's usage snippet imports names that exist
      and names the env var implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
