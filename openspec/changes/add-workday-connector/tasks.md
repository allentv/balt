# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/workday/` with `__init__.py`
      re-exporting `WorkdayConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.workday import
      WorkdayConnector"`).
- [ ] 1.2 Declare `WORKERS_SPEC` in `schemas.py` (a module-level frozen
      `StreamSpec` constant with a fixed `pa.Schema`: declared worker
      columns with `tz="UTC"` on `Hire_Date`, derived `event_date` in
      `partition_by`) and verify with tests that
      `WorkdayConnector().streams()` returns exactly that one spec and
      that a schema violating the UTC/partition rules is rejected at
      construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the authenticated request
      shape: `WorkdaySettings` (`BALT_WORKDAY_REPORT_URL`,
      `BALT_WORKDAY_USERNAME`, `BALT_WORKDAY_PASSWORD`),
      constructor-first precedence, `https`-only report URL validation,
      `format=json` appended when the configured URL lacks it (existing
      query preserved), `Authorization: Basic` derived from
      username/password on every GET, and chained error translation
      (connection failures → `ConnectionError`, 401/403 → actionable
      authentication/authorization errors naming the endpoint and usual
      causes, other non-2xx → error with endpoint and status, no
      in-process retry) — verify with tests: env-only resolution,
      constructor overrides env, missing config names
      `BALT_WORKDAY_REPORT_URL`/`BALT_WORKDAY_USERNAME`/
      `BALT_WORKDAY_PASSWORD`, non-https URL rejected naming
      `BALT_WORKDAY_REPORT_URL`, `format=json` appended and existing
      query preserved, Basic header value, unreachable host preserves
      the original failure.
- [ ] 2.2 Implement the windowed extract pipeline per design.md:
      single GET of the report URL, `Report_Entry` array validation
      (non-JSON / missing / non-array raises naming the endpoint with
      zero batches), exact client-side `[start, end)` re-check on
      `Hire_Date` (ISO-8601 parse, date-only at midnight UTC, null
      excludes the row, unparsable raises naming stream/column),
      response-level declared-column presence check with zero-batch
      failure, per-row NULL for absent non-time columns, scalar type
      checks rejecting nested values, projection onto declared columns
      only, final `(Hire_Date, Employee_ID)` sort, `event_date`
      derivation, and 10,000-row batch slices — verify with tests:
      boundary rows kept/dropped, split ordering of shuffled input,
      batching at `_BATCH_ROWS=2`, extra source fields dropped, nested
      value raises, malformed body raises.
- [ ] 2.3 Write `tests/test_workday_connector.py` with a canned
      transport covering the five required cases (populated window via
      `assert_connector_contract`, empty window yielding zero batches
      with `spec.schema`, idempotent rerun producing identical batches,
      error handling for missing config / 401 / 403 / 500 / malformed
      body, schema drift: an extra report field leaves the stream
      unchanged and a declared column missing from every row raises
      naming stream/column with zero batches) plus URL construction and
      Basic-header coverage — verify `pytest tests/test_workday_connector.py`
      passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `WorkdayConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the three
      `BALT_WORKDAY_*` variables and monkeypatching the transport seam
      with a populated fake `Report_Entry` response — verify the gate
      collects `WorkdayConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Expand `src/balt/connectors/workday/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the three
      `BALT_WORKDAY_*` variables; tenant-side report contract: Advanced
      report on Worker, Enable as Web Service, Web Services → View URLs
      → Copy URL, required output columns and ISU sharing, no required
      prompts; the `workers` stream with its window field and declared
      columns; single-response/no-pagination behavior; usage snippet
      with `ExtractWindow`) and seed `CHANGELOG.md` with the initial
      revision entry — verify the README's usage snippet imports names
      that exist and names the env vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
