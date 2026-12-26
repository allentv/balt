# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, and exact
client-side half-open window re-checks; the google_play_console exemplar
adds the report-download-and-parse posture (fetch a whole documented
report/query response, then project and batch). This connector follows
that pattern for a Workday HCM custom report served through
Reports-as-a-Service (RaaS).

Driver facts verified against official Workday sources (Workday's
developer docs and admin guides are public; where official pages are
silent — chiefly HTTP Basic on the JSON GET — the note says so and names
the vendor docs that corroborate):

- **Enable a report as a web service**: Workday lets you enable advanced
  and search reports as web services and access "report results through
  URLs" for "Integrations between Workday and external business services"
  and "External reporting tools to access Workday data"; output options
  are CSV, GData, **JSON**, RSS, Simple XML, Workday XML, and "You can
  use the JSON output option in system-to-system integrations that
  require the JSON format"
  (https://developer.workday.com/documentation/hto1529968349582/ConceptReportsasaServiceRaaS).
- **GET RaaS constraint**: "To successfully execute GET RaaS requests for
  custom reports that are enabled as web services, ensure that the report
  owner's username doesn't contain a backslash (\) character"; Workday
  recommends copying standard reports to custom reports before enabling
  them as web services so Workday updates don't break integrations
  (same page).
- **Report output URL**: the pattern is
  `https://<workday-url>/<tenant>/<username>/<report_name>?<prompt_1>=<v1>&<prompt_2>=<v2>&format=<format>`
  where `<username>` is the report owner, `<report_name>` replaces spaces
  with underscores, prompt parameters use the Label/Prompt XML Alias from
  the Prompts tab, instance prompts use `<prompt>%21WID=<WID>` (multi:
  `WID_1!WID_2`), and "Valid values for format include: csv, gdata, json,
  rss, simplexml"; worked example
  `https://www.myworkday.com/gms/lmcneil/Organization_Headcount?Organization%21WID=…&Include_Subordinate_Organizations=1&format=json`
  (Reporting and Analytics Admin Guide, "Concept: Accessing RaaS Output",
  https://doc.workday.com/content/dam/fmdita-outputs/pdfs/admin-guide/en-us/Admin-Guide-Reporting-and-Analytics.pdf).
- **How a tenant publishes the endpoint**: on the report definition,
  **Web Services → View URLs** (REST-based); "You must enter values for
  required prompts before you can access report output", then download the
  output file or right-click → **Copy URL** (same admin guide). The
  Studio admin guide documents the `workday-out-rest` Extra Path as
  `customreport2/<tenant_name>/<username>/<report_name_in_XML_format>`
  (https://doc.workday.com/content/dam/fmdita-outputs/pdfs/admin-guide/en-us/Admin-Guide-Workday-Studio.pdf),
  and vendor docs use the full form
  `https://HOST/ccx/service/customreport2/TENANT/REPORT_OWNER/REPORT_NAME?format=json`
  (https://www.elastic.co/docs/reference/integrations/workday,
  https://docs.workato.com/en/connectors/workday/workday_raas.md).
  Because at least three path forms are documented
  (`…/<tenant>/<owner>/<report>`, `…/ccx/service/customreport2/…`, and the
  rename-stable namespace `https://api.workday.com/raas/{user}/{report_name}`
  from the developer concept page), the connector takes the **full copied
  URL from configuration** instead of hardcoding any path.
- **Authentication**: official docs state report web-service feeds work
  with "SSL/HTTPS or HTTP basic authentication" and "you can use your
  Workday username and password" to sign in (RSS section of the same
  admin guide), and Studio integrations authenticate web service calls
  with an **Integration System User (ISU)** account
  (Workday Studio admin guide). Official public pages do not spell out
  "HTTP Basic on the customreport2 JSON GET" in those words; every
  published connector vendor documents exactly that — Elastic
  (customreport2 + `format=json`), Entegrata ("HTTP Basic Auth — Workday
  ISU credentials", rows under `Report_Entry`, "Workday returns the entire
  report in a single response — there is no pagination",
  https://support.entegrata.com/data/collector/data-connectors/workday-reports),
  Toku (username form `user@tenant`, https://docs.toku.com/integrations/workday/authentication).
- **Response shape**: rows come back under a `Report_Entry` JSON array
  (the key appears in official developer docs, e.g.
  https://developer.workday.com/documentation/rpv1519338225087/facetedSearch,
  and in vendor response schemas), and empty values are omitted rather
  than sent as null — matching Workday's documented REST behavior "If a
  field value is empty, the name/value pair is not included in the
  response" (https://developer.workday.com/documentation/GUID-85810465-bcfb-4fdf-a26d-55eaff3968a8-enHYPHENus/WorkdayRESTAPIFundamentals).
- **Window field**: `Hire Date` is a Workday-delivered field on the
  Worker business object (Date type) — "The Worker business object
  includes Workday-delivered fields such as **Hire Date**, **Legal Name**,
  and **Cost Center**" (Reporting and Analytics Admin Guide, "Concept:
  Business Objects, Data Sources, and Fields").
- **Scale limits**: Workday limits returned report instances to 3 million
  prefiltering on indexed data sources (1 million postfiltering for
  grouping on nonindexed), limits processing to 30 minutes for all reports
  and **6 hours for background reports, scheduled reports, and web
  services**, and caps data-source output at 2 GB for non-Prism sources
  (admin guide, "Reference: Reporting Limits").
- **Rejected surface — Workday REST API**: officially "designed for
  small, self-service transactions initiated by end-users where a quick
  return of a small set of information is required", with `limit`
  pagination capped at 100 per request, base path
  `https://{tenantHostname}/api/{serviceName}/{version}/{tenant}`, OAuth
  client-credentials tokens from `https://auth.api.workday.com/v1/token`
  (https://developer.workday.com/documentation/GUID-85810465-bcfb-4fdf-a26d-55eaff3968a8-enHYPHENus/WorkdayRESTAPIFundamentals,
  https://developer.workday.com/documentation/vle1524593542839/AuthenticateUsingtheClientCredentialsGrantType).
  It is a poor fit for bulk HCM extraction, and no public page verifies a
  windowable last-modified timestamp on its worker resources.
- **Rejected surface — WQL REST API**: officially documented
  (`GET {baseURL}/data?query=…&limit=&offset=`, tenanted host
  `https://{hostname}/api/wql/{version}/{tenant}`, JSON `{"total","data"}`
  shape, results cached 10,000 rows / 30 minutes, max 1 million rows)
  (admin guide, "Reference: WQL REST API" and "Concept: Pagination of WQL
  Query Results"). Rejected because queries and field aliases are
  tenant-specific (defeating a fixed house schema), the short-lived server
  cache weakens rerun determinism, and public docs don't specify how a
  tenanted-host WQL call authenticates.

## Goals / Non-Goals

**Goals:**

- A `WorkdayConnector` with `name = "workday"` exposing the fixed
  `workers` stream, behaviorally isomorphic to the buildkite/auth0
  connector obligations (same error wording shape, same zero-batch drift
  guarantee).
- Window placement on the immutable `Hire_Date` column with exact
  half-open client-side filtering and deterministic
  `(Hire_Date, Employee_ID)` batch order, so reruns over an unchanged
  report are byte-identical.
- ISU HTTP Basic authentication and the report URL configured through
  `BALT_WORKDAY_*` environment variables with constructor-first
  precedence; stdlib-only HTTP behind an injectable transport seam so
  tests need no network.
- The mandated five test cases plus URL/format, auth-header, and
  boundary coverage, all with a mocked transport; a `tests/contract_cases/workday.py` entry,
  README, and CHANGELOG per house layout.

**Non-Goals:**

- No third-party Workday SDK and therefore no `balt-etl[workday]` extra —
  the house rule (AGENTS.md, ADR 0003) keeps the transport stdlib-only,
  and an HTTPS GET with a Basic header needs no SDK. No OAuth
  client-credentials token flow in this revision (see Risks).
- No server-side window pre-filter: RaaS filters are report prompts whose
  labels/aliases are tenant-specific, so a generic server-side date
  predicate cannot be built; windowing is exact and client-side.
- No report discovery or introspection: no `?xsd` fetch, no metadata
  calls, no `wdReportMetadata`-style schema endpoint — the schema is the
  connector's declared contract (Proposal → What Changes).
- No pagination handling (Workday returns the whole report in one
  response — no paging parameters exist), no CSV/RSS/XML output formats
  (JSON only; the admin guide also warns CSV column order may not match
  the report definition), no writes of any kind, no report scheduling.
- No change-data-capture semantics: windows key on hire date, so status
  and termination changes to older workers are not re-extracted (same
  posture as auth0's creation-time windows; see Decision 3).
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design Decision 7).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/workday/` folder with `__init__.py`
   re-exporting `WorkdayConnector`, `connector.py`, `schemas.py`,
   `README.md`, `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary,
   schemaless sources → caller-declared bindings, no `schemas.py`), a
   Workday worker report is a contract-shaped SaaS output with a fixed
   house column set (the connector's README *is* the data contract), so
   streams are declared once as module-level frozen `StreamSpec`
   constants in `schemas.py` — the postgres/buildkite pattern named in
   AGENTS.md.
2. **Integration surface: RaaS JSON GET with the copied report URL.**
   The connector issues one `GET <BALT_WORKDAY_REPORT_URL>?format=json`
   per extract (appending `format=json` when the configured URL lacks it,
   preserving any baked-in prompt parameters). The URL comes from
   Workday's own **Web Services → View URLs → Copy URL** workflow rather
   than a hardcoded path, because Workday documents several path forms
   (see Context); this makes every documented form work unchanged.
   Alternatives rejected: Workday REST API (officially small-set,
   limit-100 paging, no verified windowable timestamp — see Context),
   WQL (tenant-specific queries defeat a fixed schema; cache weakens
   determinism; auth unverified), SOAP (no stdlib XML/SOAP client, and
   house HTTP stays stdlib), CSV (parseable via pyarrow but official docs
   warn column order may not match the report definition; JSON carries
   typed values and the documented `Report_Entry` array).
3. **One stream, `workers`, windowed on `Hire_Date`.** `Hire_Date` is
   immutable, so a given row's window membership never changes between
   reruns (the auth0 Decision 4 rationale). Report date/datetime values
   are parsed as ISO-8601 UTC — date-only `YYYY-MM-DD` at midnight UTC,
   so a day-aligned window `[D, D+1)` contains exactly that day's hires.
   The consequence — status/termination changes to existing workers are
   not re-extracted — is accepted for v1 and documented; a full roster
   loads by backfilling a window covering all hire history. Timestamp
   columns use `pa.timestamp("us", tz="UTC")`; `event_date` (date32) is
   derived from `Hire_Date`'s UTC date so `overwrite_partition` reruns
   are idempotent.
4. **Client-side exact window filter is authoritative.** Prompt values or
   report filters baked into the copied URL may narrow what the report
   returns, but membership is decided only by
   `window.start <= Hire_Date < window.end` evaluated in the connector —
   same rule as buildkite's `created_from/created_to` and auth0's Lucene
   pre-filter: server behavior never decides correctness.
5. **No pagination: single response, fetch-then-sort-then-batch.** The
   whole `Report_Entry` array is validated and window-filtered before the
   first batch is yielded (a malformed body or drift error can never emit
   partial results), rows are sorted by `(Hire_Date, Employee_ID)` —
   Employee_ID being the declared identity column — and emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows (`_BATCH_ROWS`, postgres/buildkite constant). No wall-clock
   time enters the pipeline; bounds come only from `ExtractWindow`.
6. **Config: `WorkdaySettings` (`pydantic-settings`) + constructor
   override.** Fields `report_url`, `username`, `password` load from
   `BALT_WORKDAY_REPORT_URL`, `BALT_WORKDAY_USERNAME`,
   `BALT_WORKDAY_PASSWORD` (each field description names its variable);
   explicit constructor arguments win; a missing value raises naming the
   variable. The report URL must parse as `https://` (credentials never
   travel over plain http); a `http://` value raises naming
   `BALT_WORKDAY_REPORT_URL`.
7. **Authentication: HTTP Basic on every request.** Each data request
   sends `Authorization: Basic base64(username:password)` (ISU
   credentials, typically `ISU_…@tenant`). There is no token exchange, so
   no clock, expiry, or refresh logic enters `extract()` (zuora/auth0
   precedents fetch tokens once per extract; here there is nothing to
   fetch). HTTP 401 → actionable error naming the endpoint and the usual
   causes (wrong/rotated ISU password, username missing the `@tenant`
   suffix); 403 → report not shared with the ISU or missing domain
   security. All HTTP failures chain to the original exception;
   connection-level failures raise `ConnectionError` preserving the
   cause.
8. **No in-process retries.** Non-2xx responses (including 429/5xx, whose
   existence Workday doesn't document per-endpoint) raise an actionable
   error carrying endpoint and status; the orchestrator re-runs the same
   window, which stays idempotent under Decision 5 (gong/auth0
   precedent: report `Retry-After`-style headers if present, never sleep
   or retry inside the connector).
9. **Schema drift and type rules follow the buildkite/auth0 rules
   exactly.** The fetched `Report_Entry` array is checked before
   projection: a declared column absent from *every* row raises naming
   stream and column with zero batches; absent from *some* rows emits
   NULL (JSON-absent ≡ SQL NULL — which matches Workday's documented
   omission of empty values); undeclared fields are dropped. Time-column
   values must be strings parsing as ISO-8601 (date-only → midnight
   UTC); null/absent `Hire_Date` excludes the row (SQL NULL semantics);
   a non-string or unparsable time raises naming stream and column. A
   non-time scalar column holding an object/array raises naming stream
   and column. `event_date` is derived from `Hire_Date`, never read from
   the source.
10. **Report contract vs. drift errors.** The README specifies the
    tenant-side report contract: an Advanced custom report on Worker
    published as a web service with columns whose output keys are exactly
    `Employee_ID`, `Legal_First_Name`, `Legal_Last_Name`, `Hire_Date`,
    `Worker_Status`, `Business_Title` (matching Workday's documented
    `Employee_ID`/`Date_of_Hire`-style aliases), shared with the ISU,
    with no required prompts (or prompt values already baked into the
    copied URL). Contract columns were chosen to be populated on every
    worker row so the every-row presence check fires only on real
    contract violations, not on routinely blank data.
11. **Tests fake the transport.** `tests/test_workday_connector.py`
    injects a canned transport returning a JSON `Report_Entry` body for
    any request, covering the five mandated cases plus: URL construction
    (`format=json` appended, existing query preserved), `Authorization:
    Basic` header derivation, boundary rows kept/dropped, batching at
    `_BATCH_ROWS=2`, constructor-over-env precedence, missing config
    naming each `BALT_WORKDAY_*` variable, non-https URL rejection, 401
    and 403 wording, malformed/non-array body, unparsable time, nested
    value in a scalar column, and extra source fields dropped. The
    contract gate registers a contract-case module that sets
    the three `BALT_WORKDAY_*` variables and monkeypatches the transport
    seam, mirroring `tests/contract_cases/zuora.py`/`tests/contract_cases/auth0.py`.

## Risks / Trade-offs

- **Every extract fetches the entire report** regardless of window size,
  because RaaS has no server-side window predicate (prompts are
  tenant-specific). Window filtering still guarantees correct, partition-
  idempotent output, but a tenant with a very large Worker report pays
  the full fetch each run; official limits bound the worst case (3M
  instances, 2 GB, 6-hour web-service processing cap). If a tenant hits
  those, the actionable answer is a narrower report definition or (future
  change) prompt-based server-side date filtering.
- **The every-row presence check can false-positive** when a contract
  column is blank for *every* row in a response (Workday omits empty
  values). Contract columns are chosen to be near-universal, and the
  error names stream and column so the tenant can fix the report or the
  contract — the mandated zero-batch drift guarantee takes precedence
  over guessing (AGENTS.md test case 5).
- **Contract violations surface as drift errors, not silent type
  coercion**: a tenant report whose keys don't match the documented
  aliases raises immediately with the missing column name. This is
  deliberate — declared-schema repositories trade convenience for a
  fail-loud boundary (AGENTS.md schema policy).
- **HTTP Basic carries ISU credentials on every request**; https-only
  URL enforcement and env-based secrets (never hardcoded, never in
  fixtures) are the mitigations available on this surface without an SDK.
  Basic auth also means no token expiry behavior to model.
- **Hire-date windows do not capture worker changes**, by design
  (Decision 3); tenants needing change sync should use a Workday-delivered
  integration or a future entry-date-backed stream (the admin guide
  documents entry dates as "when data enters Workday", making them the
  natural future window field).
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the report's own official limits and by the
  orchestrator's window slicing of *output*, not of the fetch (same
  trade-off as buildkite/auth0).
- **Workday's Weekly Service Update can change report output** between
  reruns; a rerun then differs because the source changed, not because
  extraction is nondeterministic — identical to any SaaS source.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): prompt-parameterized
server-side window narrowing, additional report-backed streams (e.g. an
entry-date-windowed worker-changes stream), CSV output parsing via
pyarrow for report types that only publish CSV, and an OAuth
client-credentials bearer mode if Workday publicly documents it for RaaS
GETs.
