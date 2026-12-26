# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/vercel/` with `__init__.py`
      re-exporting `VercelConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.vercel import
      VercelConnector"`).
- [ ] 1.2 Declare `DEPLOYMENTS_SPEC` and `PROJECTS_SPEC` in
      `schemas.py` (module-level frozen `StreamSpec` constants; fixed
      `pa.Schema` with `tz="UTC"` on `created_at`/`ready_at`, nullable
      `url`/`state`/`target`/`ready_at` on deployments and
      `framework`/`created_at` on projects, derived `event_date` in
      `partition_by` for both streams) — verify with tests that
      `VercelConnector().streams()` returns exactly those two specs and
      that a schema violating the UTC/partition rules is rejected at
      construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution, the stdlib transport seam, and
      error translation per design.md: `VercelSettings`
      (`BALT_VERCEL_TOKEN` required, `BALT_VERCEL_TEAM_ID` optional,
      `env_prefix="BALT_VERCEL_"`), constructor-first precedence,
      `Authorization: Bearer` header on every request, `teamId` query
      parameter appended when a team is resolved, `_stdlib_transport`
      raising `urllib` HTTP/URL errors, `VercelAPIError` naming endpoint
      and status, 401/403 guidance naming the token/team variables, 429
      surfacing `Retry-After` + `X-RateLimit-*` with no in-process
      retry, connection failures chained into `ConnectionError`,
      malformed JSON raising naming the endpoint — verify with tests:
      env-only resolution, constructor overrides env, missing config
      names `BALT_VERCEL_TOKEN`, 429 error includes the headers without
      a retry, unreachable host preserves the original failure, body
      without the documented array raises.
- [ ] 2.2 Implement the windowed cursor pipelines per design.md:
      deployments — `since`/`until` pre-filter in JavaScript epoch
      milliseconds with `limit` page size, `pagination.next` fed back as
      `until` while `since` stays at the window start, stop conditions
      (cursor absent / at-or-before window start / unchanged from the
      previous request), deduplication by `id`, exact client-side
      `[start, end)` re-check with integer-millisecond conversion,
      per-page declared-column presence check exempting the window time
      field, projection onto declared columns only, strict timestamp
      parsing with null-ready handling, final `(created_at, id)` sort,
      and 10,000-row batch slices; projects — `from` continuation cursor
      walked to exhaustion with the same repeat guard and dedupe, no
      server-side time filter, client-side window on `created_at` —
      verify with tests: query-string construction for both streams
      (`since`/`until`/`limit`/`teamId` and `from`/`limit`), boundary
      records kept/dropped, each cursor stop condition plus the
      no-progress guard, page-overlap dedupe, and batching at
      `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_vercel_connector.py` with a canned
      transport covering the five required cases (populated window for
      both streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 429 with rate-limit headers / malformed JSON body, schema
      drift: an extra source field leaves the stream unchanged and a
      declared column missing from every record raises naming
      stream/column with zero batches) plus query construction, cursor
      termination, dedupe, and configuration precedence — verify
      `pytest tests/test_vercel_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `VercelConnector` factory (`_vercel_contract_case`)
      in `_FACTORIES` of `tests/test_connector_contract_gate.py`, setting
      `BALT_VERCEL_TOKEN` and monkeypatching the transport seam with a
      populated fake for both streams — verify the gate collects
      `VercelConnector` and its canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/vercel/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the
      `BALT_VERCEL_TOKEN`/`BALT_VERCEL_TEAM_ID` variables; the
      `deployments`/`projects` streams with their window fields and
      declared columns; cursor pagination and stop-condition behavior;
      usage snippet with `ExtractWindow`) and seed `CHANGELOG.md` with
      the initial revision entry — verify the README's usage snippet
      imports names that exist and names the env vars implemented in
      task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-vercel-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/vercel/spec.md` exists afterwards.
