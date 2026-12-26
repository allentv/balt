# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/jenkins/` with the required layout —
  `__init__.py` (public re-exports only: `BUILDS_SCHEMA`, `BUILDS_SPEC`,
  `JenkinsConnector`, `JenkinsSettings`, `JenkinsStream`), `schemas.py`,
  `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the
  module-level fixed `pa.Schema`/`StreamSpec` for `builds` (`job`,
  `number` int64, `id`, `display_name`, `result`, `building`,
  `timestamp` `timestamp[us, tz="UTC"]`, `duration_ms`, `url`,
  `description`, derived `event_date`, `partition_by=("event_date",)`,
  default `overwrite_partition`) and `connector.py` holds
  `JenkinsConnector` plus its stream-binding dataclass — verify all five
  files exist, `python -c "from balt.connectors.jenkins import JenkinsConnector"`
  succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [ ] 1.2 Implement config resolution (constructor `url`/`user`/`token`
  override `BALT_JENKINS_URL`/`BALT_JENKINS_USER`/`BALT_JENKINS_TOKEN`
  through a `pydantic-settings` `JenkinsSettings` class whose field
  descriptions name each variable; missing value raises naming the
  variable), `streams()`, `job_pattern` default `"*"`, and unknown-stream
  lookup — verify with tests in `tests/test_jenkins_connector.py`: env used
  when constructor omits config, constructor overrides env,
  `JenkinsSettings()` loads directly from the environment, missing config
  names the `BALT_JENKINS_*` variable, unknown stream lists configured
  names
- [ ] 1.3 Write `README.md` documenting the endpoints and window mapping
  (`/api/json?tree=jobs[name]` enumeration, `allBuilds[...]{M,N}` range
  paging and the boundary stop), HTTP Basic API-token authentication, the
  read-only/no-crumb guarantee, every `BALT_JENKINS_*` environment variable
  table, the folder/multibranch limitation, the `builds` stream schema, and
  a usage example — verify: the README names each environment variable
  handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [ ] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry
  (endpoints, stream, and layout introduced by this change) — verify: the
  changelog exists and its first entry lists the `builds` stream

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
  `transport=` constructor arg returning a `TransportResponse` with raw
  body) and request construction: `GET {url}/api/json?tree=jobs[name]`,
  `GET {url}/job/<quoted-name>/api/json?tree=allBuilds[number,id,displayName,result,building,timestamp,duration,url,description]{off,off+99}`
  with `Authorization: Basic base64(user:token)` — verify with a test
  asserting the fake transport receives the expected URLs, the Basic auth
  header, the tree range, and that only GET requests are ever issued (no
  `/crumbIssuer` call)
- [ ] 2.2 Implement job enumeration + `fnmatch.fnmatchcase` pattern
  matching in ascending name order, newest-first `allBuilds` range paging
  (advance `off` by the page size; end on a short/empty page), the
  window-boundary stop (skip `timestamp >= end`, stop at the first
  `timestamp < start`), client-side exact `[start, end)` filtering on the
  epoch-millisecond `timestamp`, and extraction bounds derived solely from
  `ExtractWindow` — verify with tests: half-open filtering at both
  boundaries, historical window independent of now, pattern selects a
  subset and sorts jobs by name, builds newer than the window are skipped
  while scanning continues, deep-history window stops without requesting
  pages older than the window start (request count asserted), multi-page
  window emits every build exactly once
- [ ] 2.3 Implement spec-driven parsing and projection (declared field
  missing from a successful response raises naming stream and field before
  any batch; undeclared fields such as `_class`/`actions` dropped; nullable
  `result`/`description` pass through as NULL; `event_date` derived from
  `timestamp`), stable ordering by `(job, number)`, and 10,000-row batching
  with the whole window fetched before the first batch is yielded — verify
  with tests: missing declared field raises with zero batches, extra
  response fields absent from output, row order is job-then-number,
  `event_date` equals the UTC date of `timestamp`

## 3. Error handling

- [ ] 3.1 Raise actionable errors for 401/403 (with status and endpoint),
  other non-2xx (status, endpoint, body snippet), connection failures
  (`ConnectionError` chained from the original `urllib.error.URLError`),
  and malformed JSON or non-object payloads — verify with tests: each
  failure mode raises the expected error type and message, the chained
  cause is preserved, and no batch is emitted from a failed fetch

## 4. Contract acceptance tests

- [ ] 4.1 Add the populated-window case in
  `tests/test_jenkins_connector.py` with sanitized inline JSON fixtures and
  a fake transport covering the jobs listing and `allBuilds` pages via
  `assert_connector_contract(JenkinsConnector(...), window)` — verify: the
  contract test passes and returns the expected row counts
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
  with schema equal to `spec.schema`
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
  emit identical batches in identical order
- [ ] 4.4 Cover schema drift: an undeclared field added to the payload
  leaves the stream unchanged, and a declared field missing from the
  payload raises with zero batches emitted — verify: both drift tests pass
- [ ] 4.5 Register a `JenkinsConnector` factory in `_FACTORIES` of
  `tests/test_connector_contract_gate.py` (env vars via `monkeypatch`, fake
  transport serving one in-window build) — verify: the gate discovers the
  connector and `pytest tests/test_connector_contract_gate.py` passes

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes with no new findings
- [ ] 5.2 `pyrefly check src tests` passes with no new findings
- [ ] 5.3 `pytest -m "not integration"` passes, including
  `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive add-jenkins-connector`)
  and confirm the delta landed in `openspec/specs/connectors/jenkins/spec.md`.
