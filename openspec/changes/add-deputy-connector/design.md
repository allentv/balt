# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, and deterministic
`(time, id)` batch order. The ashby connector is the same pattern for a
POST-shaped list endpoint, which is exactly what Deputy's Resource API
presents. This connector follows that pattern for a Deputy install.

Driver facts verified against official sources (developer.deputy.com,
retrieved 2026-12-26):

- **Base URL is per-install.** "Every Deputy customer runs on their own
  subdomain" and "the API endpoint is the subdomain on the customers
  installation", e.g. install `https://simonssambos.au.deputy.com` → API
  at `https://simonssambos.au.deputy.com/api/...`
  (https://developer.deputy.com/docs/getting-started-with-the-deputy-api).
- **Auth: permanent token or interactive OAuth — no client-credentials
  grant.** The "Hello World" guide creates a permanent token at
  `https://{install}.{geo}.deputy.com/exec/devapp/oauth_clients` via the
  *Get an Access Token* button (shown once, static thereafter)
  (https://developer.deputy.com/docs/the-hello-world-of-deputy). The
  documented OAuth 2.0 flows are `authorization_code` with
  `scope=longlife_refresh_token` against
  `https://once.deputy.com/my/oauth/access_token` and renewal via
  `grant_type=refresh_token`, where "using a refresh token invalidates
  it — each renewal returns a *new* refresh token" that must be persisted
  (https://developer.deputy.com/docs/using-oauth-20). No
  `client_credentials` grant appears anywhere in the official docs;
  the overview confirms "Secured via an Oauth 2.0 process. For public
  apps this uses a combination of Implicit and code flow"
  (https://developer.deputy.com/docs/public-api-facts-and-overview).
- **Resource API read path.** Reads go to
  `POST /api/v1/resource/<Object>/QUERY` — "The method for the Resource
  API is always POST even if you are only retrieving data out"
  (https://developer.deputy.com/docs/getting-data-resources-api).
  `GET .../INFO` returns the field list, and `BULK`/`DELETE` exist for
  writes (https://developer.deputy.com/docs/resource-api-objects).
- **QUERY payload.** Body supports `search` (clauses keyed `s1`, `s2`, …,
  each `{field, data, type}`), `sort` (`{"FirstName": "asc"}` /
  `"desc"`), `start` (offset), `max`, plus `join`/`assoc`/`aggr`/`group`.
  Documented search types: `eq, gt, ge, lt, le, lk, nk, ne, in, nn, is,
  ns` (https://developer.deputy.com/docs/resource-api-objects).
- **Pagination cap.** "The resource API returns 500 records by default
  and at this time this limit cannot be increased. Instead using the
  start option in the query, you are able to skip records, allowing you
  to perform basic pagination"; `getting-data` calls it "a limitation of
  500 items per response"
  (https://developer.deputy.com/docs/resource-api-objects,
  https://developer.deputy.com/docs/getting-data-resources-api).
  There is no documented cap on *how deep* offset pagination may go.
- **`Created` is a searchable DateTime field.** The official timesheets
  guide filters it with a date-granular string:
  `{"field": "Created", "data": "2022-06-01%", "type": "gt"}` — "we are
  including a wildcard % at the end to indicate the hours and minutes do
  not matter" — and with plain dates on `Date`
  (https://developer.deputy.com/docs/retrieving-timesheets-from-deputy).
  Response timestamps are ISO-8601 with an install-local offset, e.g.
  `"Created": "2022-05-06T16:31:29+10:00"`; `StartTime`/`EndTime` are
  Unix integers (same source).
- **Employee stream.** `GET /api/v1/resource/Employee`,
  `GET .../{id}`, `POST .../Employee/QUERY` (marked *Premium and
  Enterprise* availability) with `Id`, `Company`, `FirstName`,
  `LastName`, `DisplayName`, `Active`, `StartDate`, `TerminationDate`,
  `Role`, `User`, `Creator`, `Created` (DateTime), `Modified`
  (DateTime), etc. (https://developer.deputy.com/docs/employee).
- **Timesheet stream.** `Timesheet` fields include `Id`, `Employee`,
  `Date`, `StartTime`, `EndTime`, `Mealbreak`, `TotalTime`, `Cost`,
  `Roster`, `OperationalUnit`, `IsInProgress`, `IsLeave`, `LeaveId`,
  `TimeApproved`, `PayRuleApproved`, `Discarded`, `ValidationFlag`,
  `Creator`, `Created` (Datetime), `Modified` (Datetime)
  (https://developer.deputy.com/docs/timesheet,
  https://developer.deputy.com/docs/retrieving-timesheets-from-deputy).
- **Leave stream.** `GET /api/v1/resource/Leave` and
  `POST /api/v1/resource/Leave/QUERY` (availability *Both*) with
  `Employee`, `EmployeeHistory`, `Company`, `LeaveRule`, `DateStart`,
  `DateEnd`, `Days`, `ApproverTime`, `ApproverPay`, `Comment`, `Status`
  (0–5), `ApprovalComment`, `TotalHours`, `ExternalID`, `Creator`,
  `Created`, `Modified`, `Id`
  (https://developer.deputy.com/docs/leave).
- **Rate limits.** No numeric request rate limit is published in the
  official docs; the practical ceiling the docs state is the 500-record
  response cap, and the stated guidance is to "perform the least amount
  of requests possible"
  (https://developer.deputy.com/docs/getting-data-resources-api).
  Documented response codes on Resource list endpoints: 200, 400, 401
  (auth required/invalid token), 403 (token lacks access), 404
  (https://developer.deputy.com/reference/listtimesheet-1).
- **Rejected candidates.** `TimesheetPayReturn` (payroll financials) and
  `Roster` (scheduled shifts) are real Resource objects
  (https://developer.deputy.com/docs/resource-api-objects) but are left
  to a future change; `BULK`, `DELETE`, and `/supervise/*` are write or
  management endpoints and are never called.

## Goals / Non-Goals

**Goals:**

- A `DeputyConnector` with `name = "deputy"` exposing the fixed
  `employees`, `timesheets`, and `leave` streams, behaviorally
  isomorphic to the buildkite connector's obligations (same error
  wording shape, same zero-batch drift guarantee).
- Window placement on the immutable `Created` field with exact half-open
  client-side filtering and deterministic `(Created, Id)` batch order, so
  reruns over an unchanged install are byte-identical.
- Permanent-token authentication configured through `BALT_DEPUTY_*`
  environment variables with constructor-first precedence; stdlib-only
  HTTP behind an injectable transport seam so tests need no network.
- The five mandated test cases plus QUERY-payload and pagination
  coverage, all with a mocked transport.

**Non-Goals:**

- No OAuth `authorization_code`/`refresh_token` login flow — it requires
  an interactive redirect and leaves rotation state (a refresh token that
  is invalidated when renewed) that a stateless ETL job cannot manage;
  the permanent token is the documented server-to-server credential.
- No third-party SDK and therefore no `balt-etl[deputy]` extra — the
  house rule (AGENTS.md, ADR 0003) keeps the HTTP transport
  standard-library only, and a static bearer token on JSON POSTs needs
  no SDK.
- No `INFO`-based schema introspection, no joins/aggregations
  (`join`/`aggr`/`group`), no `TimesheetPayReturn` or `Roster` streams,
  no webhooks, and no write or `/supervise/*` endpoints.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design Decision 7).
- No change-data-capture on `Modified`: windows key on `Created` (see
  Decision 2).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/deputy/` folder with `__init__.py` re-exporting
   `DeputyConnector`, `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Deputy resources are
   documented fixed objects with enumerated data elements (the `INFO`
   endpoint even publishes the field list), so streams are declared once
   as module-level frozen `StreamSpec` constants in `schemas.py` — the
   postgres/buildkite pattern named in AGENTS.md.
2. **Three streams; all windowed on `Created` (immutable).** Offset
   pagination sorted by `Id` only stays duplicate/miss-free if the window
   field never changes under it: `Timesheet.Date`/`StartTime` shift when
   a manager edits a shift, and `Modified` moves on every edit, so both
   were rejected for windowing (auth0's `updated_at` rationale).
   `Created` is "the time the record was originally created" — immutable
   — so an ascending-`Id` scan is stable under concurrent tenant
   activity and `event_date` partitions never drift between reruns.
   The shift date, start/end times, and approval fields are still
   emitted as columns for analysis. The consequence — later edits to a
   record do not re-emit it — is the standard creation-time trade-off
   (auth0 Decision 4). `leave` windows on `Created` rather than
   `DateStart` for the same reason (leave requests can be amended).
3. **Authentication: install permanent token, no OAuth dance.** The
   connector sends `Authorization: Bearer <token>` on every request,
   with `token` from `BALT_DEPUTY_TOKEN` (and install URL from
   `BALT_DEPUTY_BASE_URL`, e.g. `https://acme.au.deputy.com`, trailing
   slash stripped). This is the "permanent token" path the Hello World
   guide documents for a single-install integration; `client_credentials`
   does not exist (verified above), and the alternative
   (`authorization_code` + rotating `refresh_token`) needs interactive
   setup plus durable refresh-token state, which fights the house
   stateless-extract model. The token is static config: unlike zuora's
   expiry-driven flow there is no token request per extract and no
   `expires_in` clock comparison anywhere (no wall-clock in `extract()`).
4. **Read-only QUERY requests, POST by necessity.** Deputy's reads are
   `POST /api/v1/resource/<Object>/QUERY` — the API explicitly documents
   POST as "always … even if you are only retrieving data out", so the
   house "read-only GETs" intent is honored as *read-only QUERY
   requests*: the connector never touches `BULK`, `DELETE`,
   `POST /resource/<Object>` (create/update), or `/supervise/*`.
5. **Server-side pre-filter + exact client-side half-open re-check.**
   Each QUERY carries
   `search: {s1: {field: "Created", data: <start UTC date − 1 day>, type: "ge"}, s2: {field: "Created", data: <end UTC date + 2 days>, type: "lt"}}`
   with `YYYY-MM-DD` date-granular bounds. Date granularity plus the
   ±1–2 day widening is deliberate: the docs demonstrate date-granular
   `Created` comparisons but never full-datetime semantics (offset-aware
   parse vs. string compare), and install-local response offsets span at
   most ±14 hours — so the widened server-side set is guaranteed to be a
   *superset* of `[start, end)` under either interpretation, while the
   exact client-side check (`start <= Created < end` on the parsed UTC
   instant) remains authoritative. Over-broad pre-filtering only costs a
   few records of extra traffic; a false exclusion would be silent data
   loss, so the design only ever errs outward. A null `Created` excludes
   the record (SQL NULL window semantics, matching buildkite/valkey).
6. **Deterministic pagination and batching mirror buildkite.** Every
   request sorts `{"Id": "asc"}` and pages with `start`/`max` where
   `max = 500` (the documented hard cap); `start` advances by the number
   of records returned and a page shorter than `max` ends the scan — no
   total-result cap exists, so no window-splitting recovery is needed
   (unlike auth0's 1,000-result search cap). The whole window is fetched
   before the first batch is yielded (a failed page can never emit
   partial results), rows are sorted by `(Created, Id)` (instants, not
   strings — offsets differ per record), and emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. `event_date` is the UTC date of `Created` so
   `overwrite_partition` reruns are idempotent.
7. **Config: `DeputySettings` (`pydantic-settings`) + constructor
   override.** Fields `base_url`, `token` load from
   `BALT_DEPUTY_BASE_URL`, `BALT_DEPUTY_TOKEN` (each field description
   names its variable); explicit constructor arguments win; missing or
   empty values raise naming the variable. Requests go to
   `<base_url>/api/v1/resource/<Object>/QUERY`.
8. **Errors: chained and actionable, no in-process retry.** Connection
   failures raise `ConnectionError` preserving the original exception
   (`raise … from exc`). HTTP 401/403 raise an authentication/permission
   error naming the endpoint and status (usual causes: revoked or
   wrong-install token; the `Employee` endpoints additionally require
   the Premium/Enterprise plan). 429 responses surface any rate-limit
   headers verbatim with **no automatic retry** — the house precedent
   (gong reports `Retry-After` without retrying; hubspot, x_ads, auth0
   raise actionable 429s) — and since no numeric rate limit is
   published, requests are strictly sequential with one page in flight
   to keep burst behavior minimal; the orchestrator's rerun of the same
   window stays idempotent under Decision 6. Malformed (non-JSON or
   non-array) bodies raise naming the endpoint before any batch.
9. **Schema drift follows the buildkite rules exactly.** Each page is
   checked before projection: a declared column absent from *every*
   record of a page raises naming stream and column with zero batches; a
   column missing from only some records emits NULL (JSON-absent ≡ SQL
   NULL), which is why every column is nullable in the schemas.
   Undeclared fields (including `_DPMetaData` and join payloads) are
   dropped. Timestamp columns (`created`, `modified`, `start_time`,
   `end_time`) parse ISO-8601 offsets or Unix integers to tz-aware UTC
   instants and a non-parseable value raises naming stream and column;
   `Date`/`DateStart`/`DateEnd`/`StartDate`/`TerminationDate` parse the
   leading `YYYY-MM-DD` calendar date (Deputy returns install-local
   datetimes such as `2022-05-06T00:00:00+10:00` for these) into
   `date32`. Booleans accept Deputy's JSON booleans and null; integers
   and floats type-check against their declared Arrow types.
10. **Tests fake the transport.** `tests/test_deputy_connector.py`
    injects a canned ashby-style transport
    (`(url, headers, body) -> (status, text)`) covering the five
    mandated cases plus: QUERY body construction (`search` with the
    widened `ge`/`lt` bounds, `sort`, `start`, `max`), boundary
    records kept/dropped by the client-side check, short-page
    termination, `start` advancing by page length, bearer header
    presence, 401/403 and 429 handling, malformed body, constructor
    precedence over `BALT_DEPUTY_*` env vars, missing-config error text,
    and batching at `_BATCH_ROWS = 2`. The contract gate registers a
    `DeputyConnector` factory in `tests/contract_cases/deputy.py` that sets the two
    `BALT_DEPUTY_*` variables and monkeypatches the transport, mirroring
    `tests/contract_cases/zuora.py`.

## Risks / Trade-offs

- **Datetime pre-filter semantics are not contractual.** Mitigated by
  Decision 5's date-granular widened bounds (superset by construction);
  the worst case is a denser server-side result set, and correctness
  always rests on the exact client-side check.
- **`Employee` QUERY is documented as Premium/Enterprise only.** On
  lower-tier installs that stream may 403; the actionable auth error
  says so, and `timesheets`/`leave` are documented as available on both
  tiers.
- **Offset pagination over a live install** can pick up a record created
  mid-scan if the window includes the present; a rerun of an unchanged
  window is still byte-identical (the mandated idempotency guarantee),
  and `Id`-ascending order means concurrent inserts never shift earlier
  pages.
- **No published numeric rate limit** means the connector cannot
  proactively pace; sequential single-request traffic plus the actionable
  429 posture (no in-process retry) is the house answer.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/auth0).
- **`event_date` is derived from `Created` (UTC), not the local shift
  date**, so partition membership is stable even if a timesheet's shift
  date is later edited; analysts wanting local shift dates use the
  emitted `date` column.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): `rosters` and
`TimesheetPayReturn` streams, a `Modified`-keyed change stream if a
stable order key becomes available, and joins for employee display names
if denormalization is worth the payload.
