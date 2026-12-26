# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, and deterministic
`(time, id)` batching. The ashby connector is the same pattern for
POST-style list endpoints. This connector follows that pattern for the
ServiceNow Table API.

Driver facts verified against official sources:

- **Endpoint**: `GET /api/now/table/{tableName}` (default URL
  `/api/now/table/{tableName}`; versioned form
  `/api/now/{api_version}/table/{tableName}`) retrieves multiple records;
  the API's own documentation uses `incident` as its example table
  (https://www.servicenow.com/docs/r/australia/api-reference/rest-apis/c_TableAPI.html).
  The `api_version` parameter notes that **version 1 returns error 404
  when a valid query has no results, while version 2 returns 200 with an
  empty array** — so the connector uses the default unversioned URL, where
  a valid empty query answers 200 with only an empty `result` array
  (same page, "Status codes" / "Response body parameters").
- **Auth**: "By default, ServiceNow REST APIs use basic authentication or
  OAuth to authorize user access"; every request needs an
  `Authorization` header with sufficient credentials and the user is
  subject to access control like an interactive user; invalid basic
  credentials return HTTP 401
  (https://www.servicenow.com/docs/r/api-reference/rest-api-explorer/c_RESTAPI.html).
  OAuth 2.0 client credentials is also available
  (`grant_type=client_credentials` posted to the instance's
  `oauth_token.do` with `client_id`/`client_secret`, returning
  `access_token`/`expires_in`), configured under Machine Identity Console
  with an **access token lifespan defaulting to 1800 seconds**
  (https://www.servicenow.com/docs/r/platform-security/authentication/configure-an-oauth-client-credential-grant.html,
  https://www.servicenow.com/docs/r/xanadu/api-reference/rest-api-explorer/r_RESTOAuthExample.html).
- **`sysparm_query`**: encoded query with operators `=`, `!=`, `LIKE`,
  `STARTSWITH`, `ENDSWITH`, `^` (AND), `^OR`; comparison operators
  `>`, `<`, `>=`, `<=` (including on date fields, e.g.
  `sla_due>=javascript:gs.daysAgoStart(0)`) and `BETWEEN a@b` are
  documented in the operators reference; sorting uses the `ORDERBY<col>`
  / `ORDERBYDESC<col>` clauses (e.g.
  `active=true^ORDERBYnumber^ORDERBYDESCcategory`)
  (https://www.servicenow.com/docs/r/australia/platform-user-interface/r_OpAvailableFiltersQueries.html,
  Table API page above). If part of a query is invalid the instance
  **ignores the invalid portion by default**
  (`glide.invalid_query.returns_no_rows` flips that behavior).
- **Pagination**: `sysparm_limit` is "maximum number of records to
  return… use `sysparm_offset` to paginate", **default 10000, no
  documented maximum** — there is **no 1,000-result search cap** (that is
  an Auth0 property, not ServiceNow's); "unusually large `sysparm_limit`
  values can impact system performance". `sysparm_offset` defaults to 0
  and must not be negative. The response carries a `Link` header with
  `rel="next"`/`rel="prev"`/`rel="first"`/`rel="last"` URLs and an
  `X-Total-Count` header (Table API page above).
- **The limit is applied before ACL evaluation**: a page can return fewer
  rows than `sysparm_limit` (even zero) while matching records exist
  beyond the ones the server took first, and the docs advise rearranging
  the record order so accessible records return first (Table API page,
  `sysparm_limit` entry). This drives the pagination stop rule
  (Decision 5).
- **Projection params**: `sysparm_fields` is a comma-separated list of
  fields to return and **invalid fields are ignored**;
  `sysparm_display_value` defaults to `false`, returning actual database
  values, and for "Date fields: The database value is in UTC format,
  while the display value is based on the user's time zone";
  `sysparm_exclude_reference_link` defaults to `false`;
  `sysparm_no_count` (default `false`) controls the `select count(*)`
  executed for the record count (Table API page above).
- **Response shape**: a list GET answers `200` with
  `{"result": [ … ]}`; the official example record (incident
  `INC0000046`) shows every scalar as a JSON **string**
  (`"state": "1"`, `"made_sla": "true"`, `"sys_mod_count": "4"`), every
  timestamp as `"yyyy-MM-dd HH:mm:ss"` (`"sys_created_on":
  "2015-11-01 22:05:30"`), and every non-empty reference field as an
  object `{"link": …, "value": <sys_id>}` while empty references are `""`
  (Table API page, "Response body parameters" example).
- **Timestamps**: database date values are UTC and the response format
  carries no offset; community reports that appending a trailing `Z` to
  datetime filter values can make the Table API return zero rows, so
  bounds are formatted as plain `yyyy-MM-dd HH:mm:ss`
  (https://www.servicenow.com/community/developer-forum/table-api-not-returning-response-when-z-is-included-in-timestamp/m-p/3481953).
  The Table API has **no `sysparm_start_time` parameter** (verified
  absent from the official parameter list) — incremental filtering is the
  encoded query in `sysparm_query`.
- **Status codes** the connector must translate: 400 (bad request /
  invalid headers), 401 (not authorized — invalid basic credentials),
  403 (not permitted — ACL/business-rule constraints), 404, 405, 406,
  415, 500, 502, 503 (no 429 is documented)
  (https://www.servicenow.com/docs/r/api-reference/rest-api-explorer/r_RESTAPIHTTPResponseCodes.html).
- **ACLs hide fields**: "Fields for which the calling entity does not
  have rights to because of ACLs are not returned in a REST query
  response" — this interacts with the mandated zero-batch drift rule
  (https://www.servicenow.com/docs/r/api-reference/rest-api-explorer/c_RESTAPI.html).
- **Table field evidence**: the official incident response example shows
  `number`, `state`, `priority`, `impact`, `urgency`, `severity`,
  `category`, `subcategory`, `short_description`, `description`,
  `caller_id`, `assignment_group`, `assigned_to`, `opened_by`,
  `opened_at`, `resolved_at`, `closed_at`, `close_code`, `active`,
  `sys_id`, `sys_created_on`, `sys_updated_on`; the Change Management
  API examples show `number`, `state`, `type`, `risk`, `category`,
  `short_description`, `description`, `justification`, `approval`,
  `close_code`, `closed_at`, `assignment_group`, `assigned_to`,
  `requested_by` on `change_request`
  (https://www.servicenow.com/docs/r/australia/api-reference/rest-apis/change-management-api.html);
  the SCIM API's official field mapping maps `userName`→`user_name`,
  `displayName`→`name`, `emails.value`→`email`, `active`→`active`,
  `title`→`title`, `department`→`department`, `manager`→`manager`,
  `meta.created`→`sys_created_on`, `meta.lastModified`→`sys_updated_on`
  (https://www.servicenow.com/docs/r/api-reference/rest-apis/scim-api.html).
- **Aggregate API** exists as `GET /api/now/stats/{tableName}`
  (https://www.servicenow.com/docs/r/australia/api-reference/rest-apis/c_AggregateAPI.html)
  but returns grouped statistics, not rows (see Non-Goals).

## Goals / Non-Goals

**Goals:**

- A `ServiceNowConnector` with `name = "servicenow"` exposing the fixed
  `incident`, `change_request`, and `sys_user` streams, behaviorally
  isomorphic to the buildkite connector's obligations (same error wording
  shape, same zero-batch drift guarantee).
- Window placement on the immutable `sys_created_on` with exact half-open
  client-side filtering and deterministic `(sys_created_on, sys_id)`
  batch order, so reruns over an unchanged instance are byte-identical.
- Basic-auth configuration through `BALT_SERVICENOW_*` environment
  variables with constructor-first precedence; stdlib-only HTTP behind an
  injectable transport seam so tests need no network.
- The five mandated test cases plus query-construction, boundary,
  pagination-termination, and auth-header coverage, all with a mocked
  transport.

**Non-Goals:**

- No third-party ServiceNow SDK (`pysnow`, `snowpy`, etc.) and therefore
  no `balt-etl[servicenow]` extra — the house rule (AGENTS.md, ADR 0003)
  keeps the HTTP transport standard-library only, and an authenticated
  GET needs no SDK.
- No writes of any kind: the Table API also documents POST/PUT/PATCH/DELETE;
  this connector issues GET only.
- No aggregate/statistics endpoint (`/api/now/stats/{tableName}`), no
  scripted REST APIs, no attachment/import-set/aggregate-table APIs, no
  schema introspection or auto-discovery of tables and columns.
- No OAuth bearer flow in this change (verified available, see Decision
  3), no `sysparm_display_value=true` display strings, no
  `include_totals`-style counting, no in-process retries or sleeps.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design).
- No change-data-capture on `sys_updated_on`: windows key on creation
  time (Decision 4).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/servicenow/` folder with `__init__.py`
   re-exporting `ServiceNowConnector`, `connector.py`, `schemas.py`,
   `README.md`, `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary,
   schemaless sources → caller-declared bindings, no `schemas.py`),
   ServiceNow tables are documented, fixed-schema tables, so streams are
   declared once as module-level frozen `StreamSpec` constants in
   `schemas.py` — the postgres/buildkite pattern named in AGENTS.md.
2. **Three streams: `incident`, `change_request`, `sys_user`; stream name
   equals table name.** `incident` is the flagship ITSM record (the
   Table API's own examples use it) with verified columns; the
   `change_request` stream carries high-value risk/approval analytics with
   columns verified in the Change Management API examples; `sys_user` is
   the base-platform user dimension present on every instance and the join
   anchor for `caller_id`/`assigned_to`/`requested_by` sys_ids, with its
   columns verified through the official SCIM mapping. Naming streams
   after their tables makes the mapping from stream to
   `/api/now/table/{stream}` self-documenting. `sn_customerservice_case`
   (CSM) and `sn_hr_core_case` (HRSD) were rejected: they require paid
   applications not present on every instance, so they are follow-up
   candidates for tenant-specific changes rather than connector defaults.
3. **Authentication: HTTP basic, not OAuth client credentials.** Both are
   official (verified above); basic is chosen because (a) it works on
   every instance with zero configuration, whereas client credentials
   requires creating a Machine Identity Console integration record with
   roles and an OAuth application user; (b) it is stateless — ServiceNow
   access tokens default to a 1800-second lifespan, which a large
   windowed extract can outlive, while basic credentials cannot expire
   mid-extract, keeping `extract()` free of token-refresh and clock logic
   (house rule: bounds only from the window); (c) it needs no second
   token endpoint, so the transport seam handles exactly one request
   shape. The connector sends `Authorization: Basic base64(user:pass)`
   on every GET; a 401 raises an actionable error naming the
   `BALT_SERVICENOW_USERNAME`/`BALT_SERVICENOW_PASSWORD` variables
   (usual causes: wrong password, rotated service-account credential,
   missing read role). OAuth client credentials remains the documented
   upgrade path if an instance mandates it — a separate change.
4. **Windows key on `sys_created_on` for all three streams.**
   `sys_created_on` is the record-creation timestamp and never changes
   after insert, so ascending-order offset pagination over it is stable
   under concurrent tenant activity: new records append at the tail and
   updates move nothing. `sys_updated_on` (the last-update timestamp,
   mapped by SCIM to `meta.lastModified`) was rejected as the window
   field: it mutates during extraction, so rows can reorder between
   offset pages — producing duplicates or permanent misses — and would
   drift between `event_date` partitions on later runs. The consequence
   (updates to old records are not re-extracted) is the same accepted
   trade-off as the auth0 connector; a future CDC-style stream would need
   a different pagination strategy. The instance has no
   `sysparm_start_time` parameter (verified), so the window is expressed
   only through the encoded query plus the authoritative client-side
   check.
5. **Server-side pre-filter + exact client-side half-open re-check; no
   result cap, no window splitting.** Each request carries
   `sysparm_query=sys_created_on>={floor(start)}^sys_created_on<{ceil(end)}^ORDERBYsys_created_on^ORDERBYsys_id`
   with bounds formatted as plain `yyyy-MM-dd HH:mm:ss` UTC seconds
   (floor on start, ceil on end, so the pre-filter can only over-select,
   never drop an in-window record; no trailing `Z`, per the community
   report above), `sysparm_fields=<declared columns>`,
   `sysparm_display_value=false`, `sysparm_no_count=true`,
   `sysparm_limit=1000`, `sysparm_offset=<n>`, URL-encoded so `<`/`>`/`^`
   /spaces are percent-encoded. Server inclusiveness and second-level
   precision are not contractual, so every returned record is re-tested
   against `start <= sys_created_on < end` exactly like buildkite does
   with `created_from`/`created_to` — the pre-filter only narrows
   traffic; it never decides membership. Unlike auth0, there is no
   result-count cap to split around: `sysparm_limit` defaults to 10,000
   with no documented maximum, so pagination simply walks the window.
   `ORDERBYsys_created_on^ORDERBYsys_id` gives a strict total order
   (`sys_id` is unique), which is what makes offset pages non-overlapping
   and reruns identical; the client re-sorts all windowed rows by the
   same `(sys_created_on, sys_id)` key before batching.
6. **Offset pagination stops on an empty page, not a short page.**
   Because the server applies `sysparm_limit` *before* ACL evaluation, a
   page may legitimately contain fewer rows than requested while further
   accessible matches exist (verified above) — the auth0/buildkite
   short-page rule would truncate such an extraction. The fetch therefore
   starts `sysparm_offset` at 0 on every `extract()` call, advances it by
   exactly the requested page size (the server consumed that many
   pre-ACL rows), and stops only when a page returns zero records; with a
   finite result set the offset strictly increases, so termination is
   guaranteed (at the cost of one extra request per stream). The
   `Link`/`X-Total-Count` headers are deliberately unused: they are not
   needed for termination and their ACL semantics are not documented.
   Rows are materialized for the whole window before the first batch, so
   a failed page can never emit partial results; batches are
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows after the deterministic sort. Deleted records during
   pagination can shift server-side positions (accepted risk, below);
   re-running the same window is always safe.
7. **Projection and payload rules.** `sysparm_fields` requests exactly
   the declared columns (an invalid/renamed name is silently ignored
   server-side, so the response then lacks the column and the mandated
   per-page presence check raises naming stream and column with zero
   batches). The official examples establish the value shapes under
   `sysparm_display_value=false`: scalars are JSON strings, timestamps
   are `yyyy-MM-dd HH:mm:ss`, references are `{"link", "value"}` objects
   when non-empty and `""` when empty. Projection therefore: reference
   columns accept a dict (take `value`) or a string; scalar string
   columns accept strings and normalize JSON booleans/numbers to their
   string form (ServiceNow serializes choice/boolean/number fields
   variably across response modes; normalization keeps batches
   deterministic); timestamp columns parse the UTC format, empty/null →
   NULL; `None` → NULL; undeclared fields are dropped; `event_date` is
   derived from `sys_created_on` so `overwrite_partition` stays
   idempotent. A declared column missing from every record of a page
   raises before any batch; a JSON `null`/empty `sys_created_on`
   excludes the record (SQL NULL semantics), while `null` on any other
   timestamp column emits NULL.
8. **Config: `ServiceNowSettings` (`pydantic-settings`) + constructor
   override.** Fields `instance`, `username`, `password` load from
   `BALT_SERVICENOW_INSTANCE`, `BALT_SERVICENOW_USERNAME`,
   `BALT_SERVICENOW_PASSWORD` (each field description names its
   variable); explicit constructor arguments win; missing values raise
   naming the variable. The instance is the bare host
   (e.g. `acme.service-now.com`); a scheme prefix or trailing slash is
   stripped so `https://acme.service-now.com` also works, and requests
   always go to `https://<instance>/api/now/table/{table}` (read-only
   GETs, `Accept: application/json`).
9. **Error translation, no in-process retry.** Non-2xx responses raise an
   error naming the endpoint, HTTP status, and response body detail (401
   additionally points at the configured credential variables; 403 at
   roles/REST API access policies; 5xx at the instance). Connection-level
   failures raise `ConnectionError` chained to the original exception;
   non-JSON bodies and JSON without an array `result` member raise before
   any batch. No 429 is documented in ServiceNow's response-code table
   and the connector never retries or sleeps — the orchestrator re-runs
   the same window, which stays idempotent under Decision 6 (house
   precedent: gong reports `Retry-After` without retrying).
10. **Tests fake the transport.** `tests/test_servicenow_connector.py`
    injects a canned transport implementing the paged GETs, covering the
    five mandated cases plus: query-string construction for all three
    streams (pre-filter bounds without `Z`, `ORDERBY` clauses,
    `sysparm_fields`, limit/offset/display-value/no-count parameters),
    boundary records kept/dropped, offset advancing by page size and
    stopping only on an empty page (including a short page that is
    followed by more rows), reference-object normalization, batch flush
    at `_BATCH_ROWS = 2`, the `Authorization: Basic` header, and
    constructor-over-env precedence. The contract gate registers a
    `_servicenow_contract_case` factory that sets the three
    `BALT_SERVICENOW_*` variables and monkeypatches the transport seam,
    mirroring `_zuora_contract_case`.

## Risks / Trade-offs

- **ACL-hidden declared fields trigger the zero-batch drift rule.**
  ServiceNow omits fields the calling identity cannot read; if the
  service account lacks a declared field, the presence check raises
  naming stream/column. Mitigation: README documents that the read
  identity needs the declared fields' read ACLs (typically `itil` plus
  user-table read), and the error names the exact column so the operator
  can fix roles — the mandated failure, not a silent NULL fill.
- **Invalid query portions are silently ignored by default**
  (`glide.invalid_query.returns_no_rows`). The time predicate is built
  only from validated, fixed-format timestamps and known field names, so
  it cannot be the invalid part; if an instance renames a filtered field,
  the client-side half-open check still decides membership exactly — the
  worst case is a denser pre-filter (more traffic, same results).
- **ACL pre-filtering can skip accessible rows on misconfigured
  accounts.** With `sysparm_limit` applied before ACL evaluation, an
  account that cannot read the first N matches gets fewer rows per page;
  empty-page termination plus offset-advance-by-page-size still walks
  every server-side slot, but an account with *zero* read access to a
  table simply sees no rows — an identity/roles problem the README calls
  out explicitly.
- **Deletes during pagination shift server positions** and can drop a
  row from a single run (immutable sort key rules out reordering
  duplicates from inserts/updates). Accepted: rerunning the same window
  is idempotent and the next scheduled window is unaffected.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/valkey).
- **Creation-time windows do not capture updates to old records**,
  by design (Decision 4); tenants needing change sync should schedule
  frequent small windows (creation volume) or wait for a future
  `sys_updated_on` stream with a different pagination strategy.
- **Basic credentials are long-lived secrets in the environment**,
  equal in sensitivity to an OAuth client secret; mitigated by a
  dedicated read-only service account, TLS on every request, and no
  credential ever appearing in errors or fixtures (house rule).
- **No documented rate limit** means the connector cannot proactively
  throttle; strictly sequential requests, 1,000-row pages, and
  `sysparm_no_count=true` minimize request count, and any 5xx/403
  surfaces as an actionable error with an idempotent rerun.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): OAuth client-credentials
auth for instances that mandate it, `sn_customerservice_case` /
`sn_hr_core_case` streams for CSM/HRSD tenants, and a
`sys_updated_on`-based change stream once a stable recovery strategy for
mutable-order pagination is designed.
