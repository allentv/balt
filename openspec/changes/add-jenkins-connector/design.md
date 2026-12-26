# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `buildkite`
connector is the closest shipped precedent: a CI/CD `builds` stream with a
fixed envelope schema in `schemas.py`, an injectable stdlib HTTP transport
seam, exact client-side half-open window filtering, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings, so HTTP comes from the standard library.

Jenkins API facts verified against official sources:

- The remote access API serves JSON at `.../api/json` on every object, takes
  a `tree` query parameter for field selection, uses HTTP BASIC
  authentication on secured controllers, and — for CSRF — "any `GET`
  requests do not need a crumb at all", with API-token-authenticated
  requests exempt from crumb checks entirely
  (https://www.jenkins.io/doc/book/using/remote-access-api, sections
  "Remote API and security", "CSRF Protection", "Tree selection"; API
  tokens: https://www.jenkins.io/blog/2018/07/02/new-api-token-system).
- `Job` exports two build lists: `builds` is capped at the 100 most recent
  builds (`getNewBuilds()` = `getBuilds().limit(100)`), while `allBuilds`
  is the full newest-first list
  (https://github.com/jenkinsci/jenkins/blob/master/core/src/main/java/hudson/model/Job.java,
  lines ~948–962). The `tree` grammar accepts range specifiers
  `allBuilds[...]{M,N}` — half-open `[M, N)`, verified in Stapler's
  `NamedPathPruner` parser and `Property.writeTo` (`i` from `r.min` to
  `min(r.max, len)`) — shipped with Jenkins 1.568+ as JENKINS-23228
  (https://issues.jenkins.io/browse/JENKINS-23228,
  https://github.com/stapler/stapler/blob/master/core/src/main/java/org/kohsuke/stapler/export/NamedPathPruner.java).
  An explicitly named tree property is serialized regardless of its
  `@Exported(visibility=...)` threshold (`NamedPathPruner.accept` never
  consults visibility), so `allBuilds` and `number`/`url` (visibility 2)
  are reachable via `tree`.
- A build (`hudson.model.Run`) exports `number`, `id`, `displayName`,
  `result` (null while building), `building`, `description`, `duration`
  (milliseconds), `estimatedDuration`, `url`, and `timestamp` — "when the
  build is scheduled", epoch milliseconds
  (https://javadoc.jenkins.io/hudson/model/Run.html and the `@Exported`
  annotations in
  https://github.com/jenkinsci/jenkins/blob/master/core/src/main/java/hudson/model/Run.java;
  the `jenkinsapi` client likewise parses `timestamp` as epoch millis).

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream (`builds`) windowed on build `timestamp`, covering
  a pattern-selected set of top-level jobs.
- Exact half-open `[start, end)` semantics with requests bounded to the
  window (no full-history fetches).
- Deterministic batch order; read-only GETs only; contract tests green with
  HTTP mocked.

**Non-Goals:**

- Mutating anything (triggering builds, reading console logs, artifacts,
  parameters, changesets) — hence no `/crumbIssuer` flow at all.
- Jobs nested inside folders/multibranch containers (only top-level
  `jobs[name]` is enumerated; folder children are a future iteration).
- Queue or node/controller metrics streams, per-build trend metrics.
- Automatic retry on 429/5xx; the orchestrator retries idempotently.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   responses). Alternatives: `python-jenkins`/`jenkinsapi`/`api4jenkins` —
   rejected (the dependency rule keeps core deps to pyarrow +
   pydantic-settings; adding a `jenkins` extra for plain read-only JSON GETs
   buys nothing), `requests`/`httpx` — rejected (no HTTP libraries in core).
   Result: no optional extra and no pyproject change whatsoever.
2. **Job selection: one `GET /api/json?tree=jobs[name]` enumeration, then
   `fnmatch.fnmatchcase(name, pattern)` client-side**, processed in
   ascending name order (constructor `job_pattern`, default `"*"`).
   Alternatives: per-job literal URLs (rejected: no discovery, user must
   list every job), a `views` endpoint (rejected: view membership is an
   operator convention, not a source-of-truth filter). Job URLs are built
   from the configured `BALT_JENKINS_URL` plus `/job/<quoted-name>` rather
   than the listing's `url` field so the connector always talks to the
   configured host (reverse-proxy listings can advertise another origin).
3. **Window → no server-side filter; exact client-side enforcement.**
   Jenkins exposes no timestamp range parameters on `api/json`, so
   `extract()` reads only `timestamp` (epoch ms → UTC), re-checks every
   build against `start <= timestamp < end`, and never reads wall-clock
   time. This makes the half-open contract independent of the API and is
   what makes ordering/stop rules below safe.
4. **Pagination: newest-first `allBuilds` with tree range specifiers.**
   Per matched job, request
   `?tree=allBuilds[number,id,displayName,result,building,timestamp,duration,url,description]{off,off+99}`
   and advance `off += 100` while needed. `allBuilds` (not `builds`) is
   required because `builds` is capped at 100 — a window deeper than that
   would be silently truncated. Scanning skips builds with
   `timestamp >= end`, collects in-window builds, and stops at the first
   build with `timestamp < start` or on a short/empty page. Because build
   numbers are assigned in increasing order as a job schedules builds, the
   newest-first list is also newest-first by `timestamp`, so the stop
   condition never skips in-window builds while keeping requests bounded to
   the window. Alternative: page `builds` at 100 items max — rejected
   (silently drops older windows); enumerate build numbers one HTTP GET
   each — rejected (`O(history)` requests, 404 handling for deleted builds).
5. **Ordering and batching.** Rows are collected across jobs, sorted by
   `(job, number)` — job name ascending, build number ascending (numbers
   increase with `timestamp` within a job, so this is also chronological)
   — and emitted in 10,000-row batches (mirrors postgres/buildkite
   `_BATCH_ROWS`). The full window is fetched before the first batch is
   yielded, so a failed request can never emit partial results.
6. **Spec-driven projection.** Only declared columns are parsed; the job
   name from the enumeration becomes the `job` column; undeclared response
   fields (`_class`, `actions`, …) are dropped; a 200 response missing a
   declared field raises naming the stream and field before any batch;
   nullable `result`/`description` are record-level sparsity, not drift.
   `event_date` is derived as the UTC date of `timestamp`.
7. **Auth and config.** `Authorization: Basic base64(user:token)` — the
   documented remote-API auth for secured controllers; `BALT_JENKINS_URL`,
   `BALT_JENKINS_USER`, `BALT_JENKINS_TOKEN` load through a
   `pydantic-settings` `BaseSettings` subclass (`JenkinsSettings`) whose
   field descriptions name each variable; explicit constructor arguments
   win; missing values raise naming the variable. GETs need no crumb
   (official docs), so `/crumbIssuer` is never called. `HTTPError` → error
   with status, endpoint, and body snippet (401/403 worded as
   authentication/authorization failure); `URLError` → `ConnectionError`
   chained from the original error; bad JSON or a non-object payload →
   `ValueError`.
8. **Schema and load shape.** Fixed module-level `StreamSpec` in
   `schemas.py` (postgres/buildkite house pattern — Jenkins builds are a
   fixed, well-known envelope, not schemaless): `job`, `number` (int64),
   `id`, `display_name`, `result`, `building`, `timestamp`
   (`timestamp[us, tz="UTC"]`), `duration_ms` (from `duration`),
   `url`, `description`, derived `event_date`; `partition_by=("event_date",)`
   with the default `overwrite_partition` write mode so retries/backfills
   are idempotent.
9. **Package layout.** Standard five files: `__init__.py` import-only
   (re-exports `BUILDS_SCHEMA`, `BUILDS_SPEC`, `JenkinsConnector`,
   `JenkinsSettings`, `JenkinsStream`; error and transport types stay
   importable from `connector.py`, as in buildkite), `schemas.py`,
   `connector.py`, `README.md` (endpoint/window mapping, auth,
   every `BALT_JENKINS_*` variable, stream schema, usage example), and
   `CHANGELOG.md`.

## Risks / Trade-offs

- [Job schedules builds out of `timestamp` order (concurrent builds or a
  controller clock step) → the boundary stop could skip an in-window
  build] → within one job a run's number and scheduled time are assigned
  together in sequence, so ordering holds on stock controllers; the exact
  client-side `[start, end)` filter still guarantees no duplicates or
  out-of-window rows, and a test pins the stop-at-boundary behavior.
- [Windowed partitions rewrite whole `event_date` days when a partially
  overlapping window is re-extracted] → same accepted trade-off as
  postgres/buildkite; windows are expected to align to UTC days.
- [`building: true` builds change `duration_ms`/`result` after extraction] →
  out of scope: the window keys on `timestamp`; a rerun rewrites the same
  `event_date` partition with current values (idempotent by design).
- [Large `allBuilds` histories cost one range query per 100 builds until
  the window is reached] → bounded by history depth above the window
  (1 request per 100 builds), never a full-history payload; `tree` keeps
  each page to the declared envelope fields.
- [Folders/multibranch children invisible to `jobs[name]`] → documented in
  README as a limitation; selecting nested jobs is a follow-up change, not
  a contract change.

## Migration Plan

None: new files only (`src/balt/connectors/jenkins/`, one test module, one
`tests/contract_cases/jenkins.py` entry); no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, enumeration, pagination stop rule, ordering, and config
are settled above.
