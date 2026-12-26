# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/cursor/` with `__init__.py`
      re-exporting `CursorConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite/auth0 connector layout — verify the package
      imports (`python -c "from balt.connectors.cursor import
      CursorConnector"`).
- [ ] 1.2 Declare `DAILY_USAGE_SPEC` and `AUDIT_LOGS_SPEC` in
      `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `date`/`timestamp`, derived
      `event_date` in `partition_by` for both streams, `event_data` as a
      canonical-JSON string column) and verify with tests that
      `CursorConnector().streams()` returns exactly those two specs and
      that a schema violating the UTC/partition rules is rejected at
      construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the request layer:
      `CursorSettings` (`BALT_CURSOR_API_KEY`), constructor-first
      precedence, `Authorization: Basic base64("<api_key>:")` headers on
      every data request (stdlib `urllib` behind the injectable
      transport seam), and chained error translation (connection
      failures → `ConnectionError`, 401/403 → actionable authentication
      error naming the endpoint, 429 → error including `Retry-After`
      with no in-process retry, malformed JSON/shape → `ValueError`) —
      verify with tests: env-only resolution, constructor overrides env,
      missing config names `BALT_CURSOR_API_KEY`, the Basic header
      decodes to `"<key>:"`, 429 surfaces `Retry-After`, unreachable
      host preserves the original failure.
- [ ] 2.2 Implement the windowed paging pipeline per design.md: window
      split into consecutive half-open ≤30-day segments partitioning
      `[start, end)`, segment bounds sent as ISO-8601 UTC
      `startTime`/`endTime` query params for `audit_logs` and as
      epoch-millisecond `startDate`/`endDate` JSON body fields (with
      `page`/`pageSize` always present, `pageSize=500` / `pageSize=1000`)
      for `daily_usage`, short-page and `hasNextPage=false` termination,
      exact client-side half-open re-check against each segment's
      bounds, null/missing window-time exclusion, per-page
      declared-column presence check with zero-batch failure,
      projection onto declared columns only, canonical `event_data`
      JSON serialization, final `(time field, id)` sort, and 10,000-row
      batch slices — verify with tests: request construction for both
      streams, boundary records kept/dropped at window and segment
      edges, a 45-day window issued as exactly two ordered segment
      requests with each record emitted once, pagination termination
      modes, and batching at `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_cursor_connector.py` with a canned
      transport covering the five required cases (populated window for
      both streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 429 with `Retry-After` / malformed body, schema drift: an
      extra source field leaves the stream unchanged and a declared
      column missing from every record raises naming stream/column with
      zero batches) plus the request-construction and pagination cases
      from task 2.2 — verify `pytest tests/test_cursor_connector.py`
      passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `CursorConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting
      `BALT_CURSOR_API_KEY` and monkeypatching the transport seam with a
      populated fake for both streams — verify the gate collects
      `CursorConnector` and its canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/cursor/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the
      `BALT_CURSOR_API_KEY` variable; the Enterprise plan and admin
      API-key prerequisite; the `daily_usage`/`audit_logs` streams with
      their window fields and declared columns; 30-day range chunking,
      20 req/min rate limits with no in-process retry, and the hourly
      aggregation/polling-cadence note) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet imports
      names that exist and names the env var implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
