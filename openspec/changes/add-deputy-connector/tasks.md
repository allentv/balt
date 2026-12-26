# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/deputy/` with `__init__.py`
      re-exporting `DeputyConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.deputy import
      DeputyConnector"`).
- [ ] 1.2 Declare `EMPLOYEES_SPEC`, `TIMESHEETS_SPEC`, and `LEAVE_SPEC`
      in `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `created`/`modified`/
      `start_time`/`end_time`, derived `event_date` in `partition_by`
      for all three streams) and verify with tests that
      `DeputyConnector().streams()` returns exactly those three specs
      and that a schema violating the UTC/partition rules is rejected at
      construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and request plumbing per
      design.md: `DeputySettings` (`BALT_DEPUTY_BASE_URL`,
      `BALT_DEPUTY_TOKEN`), constructor-first precedence, base-URL
      trailing-slash normalization, the ashby-style stdlib transport
      seam (`(url, headers, body) -> (status, text)` POST returning
      `(status, text)`), `Authorization: Bearer <token>` on every
      request, `<base_url>/api/v1/resource/<Object>/QUERY` URL
      construction, and chained error translation (connection failures →
      `ConnectionError`, 401/403 → actionable authentication/permission
      error naming endpoint and status, malformed JSON → error naming
      the endpoint) — verify with tests: env-only resolution,
      constructor overrides env, missing/empty config names
      `BALT_DEPUTY_BASE_URL`/`BALT_DEPUTY_TOKEN`, bearer header present
      on every request, unreachable host preserves the original failure
      as a chained `ConnectionError`.
- [ ] 2.2 Implement the shared windowed QUERY pipeline per design.md:
      `search` pre-filter on `Created` with widened date-granular
      `ge`/`lt` bounds, `sort: {"Id": "asc"}` with `start`/`max`
      pagination (`max = 500`, `start` advanced by page length,
      short-page termination), exact client-side half-open `[start, end)`
      re-check on the parsed UTC instant with null-`Created` exclusion,
      per-page declared-column presence check with zero-batch failure,
      projection onto declared columns only, strict timestamp/date/typed
      parsing per design Decision 9, final `(Created, Id)` sort, and
      10,000-row batch slices — verify with tests: QUERY body
      construction (`search`/`sort`/`start`/`max`), boundary records
      kept/dropped, pagination stops on a short page and resumes at the
      next offset after a full 500-record page, batching at
      `_BATCH_ROWS = 2`.
- [ ] 2.3 Enforce read-only behavior per design Decision 4: only
      `QUERY` read requests are ever issued (no `BULK`, `DELETE`,
      resource create/update, or `/supervise/*` calls anywhere in the
      connector) — verify with a test asserting every transport call
      during a full three-stream extract targets a
      `/resource/<Object>/QUERY` path with a read payload.
- [ ] 2.4 Write `tests/test_deputy_connector.py` with a canned
      transport covering the five required cases (populated window for
      all three streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 429 with rate-limit headers / malformed non-array body,
      schema drift: an extra source field leaves the stream unchanged
      and a declared column missing from every record raises naming
      stream/column with zero batches) — verify
      `pytest tests/test_deputy_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `DeputyConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the two
      `BALT_DEPUTY_*` variables and monkeypatching the transport seam
      with a populated fake for all three streams, mirroring
      `_zuora_contract_case` — verify the gate collects
      `DeputyConnector` and its canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/deputy/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the two
      `BALT_DEPUTY_*` variables and how to create the permanent token at
      `<install>/exec/devapp/oauth_clients`; the
      `employees`/`timesheets`/`leave` streams with their window field
      and declared columns; the 500-record page cap and deterministic
      pagination; the read-only QUERY posture; a usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial
      revision entry — verify the README's usage snippet imports names
      that exist and names the env vars implemented in task 2.1.

After implementation review, archive the change
(`openspec archive add-deputy-connector`) and verify
`openspec/specs/connectors/deputy/spec.md` exists afterwards.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
