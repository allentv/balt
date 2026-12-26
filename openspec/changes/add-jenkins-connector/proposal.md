# Proposal

## Why

Jenkins is the most widely self-hosted CI server, and its build history is a
standard lakehouse dataset (deployment frequency, lead time, failure and
flake analysis), but balt has no Jenkins source: teams must export build
records manually before balt can load them. This change adds the Jenkins
connector, extracting the `builds` stream from the remote access API's
read-only JSON endpoints.

## What Changes

- New connector package `src/balt/connectors/jenkins/` with the standard
  connector layout: `__init__.py` re-exporting `JenkinsConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the fixed-schema
  CI pattern of the buildkite connector — module-level `StreamSpec`
  constants, no caller-declared bindings).
- One stream, `builds`, extracted with read-only GETs only:
  `GET /api/json?tree=jobs[name]` enumerates top-level jobs, an `fnmatch`
  pattern selects the job set (default: every top-level job), and each
  matched job is read via
  `GET /job/<name>/api/json?tree=allBuilds[number,...,description]{offset,end}`
  — the newest-first build list paged with tree range specifiers, stopping
  as soon as a build older than the window start is reached.
- Half-open `[start, end)` window enforced client-side on each build's
  `timestamp` (epoch milliseconds → UTC), derived solely from the
  `ExtractWindow` — Jenkins offers no server-side time filter, so bounds
  come from the window and never from wall-clock time.
- Fixed, explicit `pa.Schema` (tz="UTC" timestamps, `job` + `number`
  identifying each build, derived `event_date` partition column); responses
  are projected to exactly the declared fields.
- Configuration via constructor arguments falling back to
  `BALT_JENKINS_URL`, `BALT_JENKINS_USER`, `BALT_JENKINS_TOKEN`, loaded
  through a `pydantic-settings` `BaseSettings` class (`JenkinsSettings`);
  authentication is HTTP Basic with a per-user API token over the standard
  library (`urllib`) — no client library, no extra, no crumb flow (extract
  never mutates state).
- Unit tests in `tests/test_jenkins_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases, plus a `JenkinsConnector` factory entry
  in `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/jenkins`: window-bounded extraction of Jenkins builds as a
  fixed-schema stream, covering job-pattern selection, half-open window
  semantics on build timestamps, projection and schema drift,
  environment/constructor configuration, newest-first range pagination with
  a window-boundary stop, deterministic ordering, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract (half-open windows, fixed
  schemas, idempotent partition overwrite).
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport; pydantic-settings is
  already core), so `[project.optional-dependencies]` is untouched — there
  is no `jenkins` extra to declare.
- **Files:** new `src/balt/connectors/jenkins/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), new `tests/test_jenkins_connector.py`, and one factory
  entry in `tests/test_connector_contract_gate.py` (`tests/contract_cases/jenkins.py`). The
  contract gate discovers the connector automatically; `contracts.py`,
  `testing.py`, and the writers are untouched.
