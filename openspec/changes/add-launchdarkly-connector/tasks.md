# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/launchdarkly/` with `__init__.py`
      re-exporting `LaunchDarklyConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite/auth0/cursor connector layout — verify the
      package imports (`python -c "from balt.connectors.launchdarkly import
      LaunchDarklyConnector"`).
- [ ] 1.2 Declare `FLAGS_SPEC`, `ENVIRONMENTS_SPEC`, and `AUDIT_LOGS_SPEC`
      in `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `creation_date`/`changed_at`/`date`,
      derived `event_date` in `partition_by` for all three streams,
      `primary_key` on `key`/`id`, JSON columns — `tags`, `variations`,
      `defaults`, `environments`, `target_resources`, `accesses` — as
      canonical-JSON string columns, and **no** `apiKey`/`mobileKey`
      columns per design.md Decision 7) — verify with tests that
      `LaunchDarklyConnector(...).streams()` returns exactly those three
      specs and that a schema violating the UTC/partition rules is
      rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the request layer per design.md
      Decisions 3 and 8–9: `LaunchDarklySettings` (`pydantic-settings`;
      `api_token` ↔ `BALT_LAUNCHDARKLY_API_TOKEN`, `project_key` ↔
      `BALT_LAUNCHDARKLY_PROJECT_KEY`, each field description naming its
      variable), constructor-first precedence for both, raw
      `Authorization: <token>` header (no Bearer prefix),
      `LD-API-Version: 20240415` on every request, stdlib `urllib` behind
      the injectable `transport=` seam, and chained error translation
      (401/403 → actionable error including the `{code, message}` code,
      429 → `rate_limited` message with no in-process retry, connection
      failures → `ConnectionError` preserving the original, non-JSON or
      wrong-shape bodies → `ValueError` naming the endpoint) — verify
      with tests: env-only resolution for both variables, constructor
      overrides env, missing config names the specific
      `BALT_LAUNCHDARKLY_*` variable, header shapes, 401/429 wording,
      unreachable host preserves the original failure.
- [ ] 2.2 Implement the `flags` extract per design.md Decisions 4–5:
      `GET /api/v2/flags/{projectKey}` with `limit=100` and increasing
      `offset`, termination on empty `items` or `offset >= totalCount`,
      client-side exact `[start, end)` filter on `creationDate` (epoch-ms,
      tolerant of numeric-string form), projection onto declared columns
      only, canonical JSON for `tags`/`variations`/`defaults`/
      `environments`, final sort by `key` — verify with tests: boundary
      flags kept/dropped at both window edges, multi-page termination in
      both modes, undeclared fields (`_version`,
      `clientSideAvailability`) dropped, batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Implement the `audit_events` extract per design.md Decision 4:
      `GET /api/v2/auditlog` with `after = start − 1`, `before = end`
      (epoch ms, derived only from the window), `limit=20`,
      `_links.next` pagination until absent, exact client-side half-open
      re-check on `date`, projection (member/token actor fields, `target`
      specifiers and `accesses` as canonical JSON, optional
      `comment`/`title`/`titleVerb` → NULL when absent), final sort by
      `(date, id)` — verify with tests: request bounds construction
      (`after = start − 1`), boundary entries kept/dropped, multi-page
      following, records whose `target`/`member` is absent emit NULL.
- [ ] 2.4 Implement the `environments` extract per design.md Decisions
      2 and 6: audit fetch with `spec=proj/<projectKey>:env/*` and the
      same window bounds, marking rule (a `target.resources` specifier
      whose terminal segment is `env/<key>`; deeper
      `proj/P:env/E:flag/F` specifiers mark nothing; unparseable
      specifiers mark nothing without erroring), `changed_at` = maximum
      in-window audit `date` per key, environment-keyed join against the
      paged `GET /api/v2/projects/{projectKey}/environments` (follow
      `_links.next`), current configuration projected onto declared
      columns with `apiKey`/`mobileKey` never read, final sort by `key`
      — verify with tests: marked environment emitted with correct
      `changed_at`, flag-under-env entries do not mark the environment,
      multiple events collapse to one row with the max time, an
      environment with no in-window event is absent, SDK keys absent
      from output, zero marked keys yields zero batches with the
      declared schema.
- [ ] 2.5 Write `tests/test_launchdarkly_connector.py` with a canned
      transport covering the five required cases (populated window for
      all three streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 429 / malformed body, schema drift: an extra source field
      leaves the stream unchanged and a declared column missing from
      every record raises naming stream/column with zero batches) plus
      the request-construction, pagination, and join cases from tasks
      2.2–2.4 — verify `pytest tests/test_launchdarkly_connector.py`
      passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `LaunchDarklyConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting
      `BALT_LAUNCHDARKLY_API_TOKEN`/`BALT_LAUNCHDARKLY_PROJECT_KEY` and
      monkeypatching the transport seam with populated fakes for all
      three streams — verify the gate collects `LaunchDarklyConnector`
      and its canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/launchdarkly/README.md` (install
      note — no extra required, plain `pip install balt-etl`; a table of
      the `BALT_LAUNCHDARKLY_API_TOKEN`/`BALT_LAUNCHDARKLY_PROJECT_KEY`
      variables with constructor overrides; the three streams with their
      window fields and declared columns; the audit-correlated
      `environments` semantics and the SDK-key exclusion; `after = start
      − 1` bound note; 20-entries-per-page rate-limit posture with no
      in-process retry; a usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the
      README's usage snippet imports names that exist and names the env
      vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
