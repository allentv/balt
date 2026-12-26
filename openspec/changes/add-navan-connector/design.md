# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, and deterministic
slicing when the API's range budget is hit. This connector follows that
pattern for the Navan Expense API.

Driver facts verified against official Navan sources (the full API guide
at https://developer.navan.com/api/, the portal index at
https://developer.navan.com/, and Navan's official OpenAPI document at
https://app.navan.com/openapi.yml):

- **What is publicly exposed.** The developer portal documents exactly two
  surfaces: the Navan Expense API (REST, this guide) and a hosted MCP
  server (https://developer.navan.com/). The official OpenAPI document
  ("Navan Open API", `openapi: 3.0.0`) contains only two paths:
  `GET /v1/users` (tag `Users Read`, scope `users:read`) and
  `POST /v1/trips` (tag `Trips Write`, scope `trips:write`, an
  *import* endpoint). **No public read endpoint for trips/bookings or a
  timestamped traveler directory exists in either source**, so only the
  Expense API's read endpoints are candidates here.
- **Base URL and region.** All Expense API endpoints are relative to
  `https://api.navan.com/v1/expense`; EU customers must send the header
  `X-ta-region=EU` on all requests or receive `500 Internal Server Error`
  (https://developer.navan.com/api/#base-url, `#required-headers`).
- **Auth: OAuth 2.0 client credentials.** `POST`
  `https://app.navan.com/ta-auth/oauth/token` with
  `Content-Type: application/x-www-form-urlencoded` and
  `grant_type=client_credentials`, `client_id`, `client_secret`; EU
  customers use `https://app-fra.navan.com/ta-auth/oauth/token`. The
  response carries `access_token`, `token_type`, `expires_in` (43199 in
  the sample — "tokens are valid for 12 hours by default"), `scope`, and
  `company_uuid`. The guide explicitly warns **not** to send a `scope`
  parameter: "An explicit scope overrides and limits the token's
  permissions". Credentials are self-provisioned by a Navan admin under
  Settings → Integrations → the API Credential Creation Guide
  (https://developer.navan.com/api/#authentication). The OpenAPI document
  agrees (its `securitySchemes.OAuth2.clientCredentials.tokenUrl` is
  `https://app.navan.com/ta-auth/oauth/token`; its description block also
  shows the same path on `api.navan.com`).
- **`GET /v1/expense/transactions`** (generic endpoint, guide section 10)
  retrieves all nine transaction families in one request:
  `type` is a required array of `TRANSACTIONS`, `MANUAL_TRANSACTIONS`,
  `CONNECT`, `REPAYMENTS`, `FEES`, `ADJUSTMENTS`, `DAILY_REBATE`,
  `DISPUTE`, `STATEMENT_PAYMENTS`, plus at least one date parameter; each
  record carries `_type` naming the concrete family
  (`NavanCardTransactionDetails`, …). All types share a documented list of
  "common default fields" (`id`, `transaction_type`, `activity_type`,
  `transaction_date`, `posted_date`, `authorization_date`,
  `approval_status`, `vendor_name`, `employee_id`, `department`,
  `modified_timestamp`, …)
  (https://developer.navan.com/api/#generic, `#default-transaction-fields`).
  Field groups `APPROVAL`, `CUSTOM_FIELD`, `FEE`, `FLAG`, `LINE_ITEM`,
  `RECEIPT`, `REIMBURSEMENT`, `REPORTING_DATA`, `VENDOR` are included by
  default; `BOOKING` (`booking_details`), `ERP`, `INVITER`, `MILEAGE`,
  `POLICY`, `TAX`, `TRAVELER_HR` are excluded by default
  (https://developer.navan.com/api/#field-selection).
- **Date filters on transactions.** At least one date filter is required;
  dates are ISO 8601 `YYYY-MM-DD` in UTC; "Dates must be on or after the
  first day of the month two months prior to the current month"; "Date
  ranges must not exceed 93 days". Range variants exist for each single
  filter: `transaction_date.from` / `transaction_date.to`, `date.from` /
  `date.to`, etc. `date` filters by posted date; `transaction_date`
  "For Navan card and Connect card, matches posted date; for manual,
  reflects when the expense occurred"; flexible-reimbursement (ACH)
  transactions "have no posted date" and need `reimbursement_date`
  (https://developer.navan.com/api/#request-parameters).
- **`GET /v1/expense/audit-logs`** returns cursor-paginated ERP and
  accounting-settings audit events for a **required** time range:
  `from` is an "Inclusive start of the event timestamp range in RFC 3339
  format", `to` an "Exclusive end"; "`from` must be before `to`. The
  window may be at most 31 days. Lookback is limited to the start of the
  calendar month 2 months before now (UTC). `to` cannot be in the
  future." Records carry `audit_log_uuid`, `event_timestamp`
  (ISO-8601 `...Z`), `actor_id`/`actor_name`, `company_id`,
  `resource_id`, `resource_category`, `event_name`, `resource_operation`,
  and an allowlisted `event_details` object (`subject`, `field`,
  `description`, `old_value`, `new_value`). Availability is gated:
  "eligible companies… If you receive 403 Forbidden, contact your Navan
  account team." `size` (1–500, default 100) and `cursor` are documented
  query parameters (https://developer.navan.com/api/#audit-logs-list).
- **Cursor pagination (all endpoints).** Requests pass `cursor` from the
  previous response; responses are an envelope
  `{content: [...], next_cursor, has_next, has_previous, page_size,
  content_size}` and the guide's loop terminates on `has_next == false`
  (https://developer.navan.com/api/#pagination, `#best-practices`). A
  request `size` parameter is documented for `audit-logs`/`activities`/
  `users` but **not** for the transaction endpoints, so the connector
  never passes an undocumented parameter.
- **Users and activities are not windowable streams.**
  `GET /v1/expense/users` returns `id`, `email`, names, `enabled`,
  `employee_id`, HR fields… — no timestamp of any kind
  (https://developer.navan.com/api/#users-list), and the OpenAPI
  `User` schema likewise has only `birthDate` (a personal date) — no
  creation/modification time. `GET /v1/expense/activities` requires a
  single `transaction_id`, so it is a per-transaction drill-down, not a
  stream (https://developer.navan.com/api/#activities).
- **Errors.** Standard JSON body
  `{"timestamp", "status", "error", "message", "path"}`; the status table
  maps 400 (missing parameters / invalid date format), 401 (invalid or
  expired token), 403 (access denied or company not authorized for
  Expense API access), 404, 429 ("Rate limit exceeded"), 500
  (https://developer.navan.com/api/#errors). Every response carries a
  `ta-request-uuid` header; the guide's only rate-limit guidance is
  "monitor response headers and implement retry with exponential
  backoff" — **no numeric limit is published**
  (https://developer.navan.com/api/#request-ids).
- **Freshness and versioning.** "Transaction data may take up to 4 hours
  to appear in GET query results after an update." The API uses URL path
  versioning, current version `v1`; non-breaking fields/filters may be
  added to `v1` (https://developer.navan.com/api/#transaction-types,
  `#versioning-support`).

## Goals / Non-Goals

**Goals:**

- A `NavanConnector` with `name = "navan"` exposing the fixed
  `transactions` and `audit_logs` streams, behaviorally isomorphic to the
  buildkite connector's obligations (same error wording shape, same
  zero-batch drift guarantee, same deterministic ordering).
- Window placement on immutable time fields only, with exact half-open
  client-side filtering and deterministic `(time, id)` batch order, so
  reruns over an unchanged tenant are byte-identical.
- Client-credentials authentication configured through `BALT_NAVAN_*`
  environment variables with constructor-first precedence; stdlib-only
  HTTP behind an injectable transport seam so tests need no network.
- Correct behavior under Navan's documented hard limits: 93-day date-range
  cap, 31-day audit range cap, two-month lookback, `to`-not-future, and
  cursor pagination — surfaced as actionable errors or handled by
  deterministic splitting, never silent truncation.
- The five mandated test cases plus pagination, slicing, pre-filter, and
  token-request coverage, all with a mocked transport.

**Non-Goals:**

- No third-party Navan SDK and therefore no `balt-etl[navan]` extra — the
  house rule (AGENTS.md, ADR 0003) keeps the HTTP transport
  standard-library only, and a bearer-token GET needs no SDK.
- No write endpoints: `POST /v1/trips` (trip import), `PATCH
  /v1/expense/transactions`, custom-field management, and webhooks are
  out of scope — the connector is read-only GETs.
- No `users` stream (no timestamp field on either users surface — the
  window contract cannot be satisfied), no `activities` stream (requires
  a single `transaction_id`), no receipts stream (receipt links are
  per-transaction or date-filter derivable from `transactions`), and no
  MCP client (a different protocol, not the REST transport this repo
  standardizes on).
- No schema introspection or auto-discovery; no `include_field_group`
  opt-ins — only default-included field-group columns are declared, so
  the request shape stays minimal and stable.
- No in-process rate-limit retry or sleeping (orchestrator owns backoff);
  no wall-clock clamping of window bounds.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design Decision 7).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/navan/` folder with `__init__.py` re-exporting
   `NavanConnector`, `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Navan transaction and
   audit records come from a SaaS API with a documented fixed field list,
   so streams are declared once as module-level frozen `StreamSpec`
   constants in `schemas.py` — the postgres/buildkite pattern named in
   AGENTS.md.
2. **Two streams, `transactions` and `audit_logs`.** `transactions`
   covers all nine expense families via the generic endpoint in one
   stream (the shared default-field list is the fixed house schema; the
   record's own `_type` distinguishes families), which is more useful
   than nine near-identical streams. `audit_logs` is the only other
   publicly documented read surface with a windowable time field.
   Everything else was considered and rejected above (Context: users have
   no time field; activities are per-transaction; trips/bookings have no
   public read endpoint — only the OpenAPI's write `POST /v1/trips`).
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   token POST and the paginated GETs behind an injectable `transport=`
   callable (the buildkite/ashby seam), so tests swap in a canned fake.
   `pyproject.toml` gains nothing: core stays `pyarrow` +
   `pydantic-settings`. Zuora already does stdlib client-credentials
   token POST + bearer GETs, validating the auth shape used here.
4. **Windows key on immutable event times: `transaction_date` and
   `event_timestamp`.** Rejected for `transactions`: `date_modified` /
   `modified_timestamp` and `last_approver_action_date` mutate, so rows
   would drift between `event_date` partitions on later runs and records
   would move between windows; `date` (posted date) and
   `reimbursement_date` are incomplete — ACH flexible-reimbursement
   transactions "have no posted date", so a posted-date window would
   silently never see them, and `reimbursement_date` is null until
   reimbursement completes. `transaction_date` is documented for every
   type (card: matches posted date; manual: when the expense occurred),
   has matching `transaction_date.from`/`.to` server-side range filters,
   and is the economic-event date, i.e. fixed at creation for a given
   record. It is day-grained (`YYYY-MM-DD`), so the column is declared
   `pa.date32()` and a record's window instant is its UTC midnight: every
   record of a day shares one instant, so any half-open window contains
   **all** or **none** of a day's records, and `partition_by=
   ("transaction_date",)` makes `overwrite_partition` idempotent without
   a derived `event_date` (the day column *is* the partition column).
   `audit_logs.event_timestamp` is an RFC-3339 instant; that stream
   derives `event_date` (UTC date) as its partition column, the
   buildkite/zuora precedent for timestamp-keyed streams.
5. **Server-side pre-filter + exact client-side half-open re-check.**
   For `audit_logs` the server bounds are the window bounds verbatim —
   the API documents `from` as inclusive and `to` as exclusive, exactly
   `ExtractWindow` semantics — and padding is deliberately avoided
   because `to` cannot be in the future. For `transactions` the `.from`/
   `.to` date-range inclusiveness is **not documented**, so each request
   pads one day on each side: `from = slice.start.date() − 1 day`,
   `to = (slice.end − 1µs).date() + 1 day`. That span is correct under
   either inclusiveness reading: under inclusive bounds the two extra
   days' records fall outside the window and are dropped by the
   client-side check; under exclusive bounds no needed day is lost. In
   both streams every returned record is re-tested against
   `start ≤ t < end` exactly like buildkite's `created_from`/
   `created_to` — the pre-filter only narrows traffic; it never decides
   membership.
6. **Range caps → deterministic window slicing, no reactive 400
   splitting.** `transactions` requests are sliced into consecutive
   half-open sub-windows of at most 90 days
   (`[start, start+90d)`, `[start+90d, start+180d)`, …, last ends at
   `end`); with the ±1-day padding the server-side date span is ≤ 93
   days, the documented cap. `audit_logs` is sliced at 30 days (cap 31).
   Slices derive only from window bounds, are disjoint, and each record
   falls in exactly one slice. Unlike buildkite (where a result-count
   cap forces reactive midpoint splitting), a Navan 400 can also mean
   lookback exceeded, future `to`, or a bad parameter — so 400s are
   surfaced with the API's `message` rather than treated as a split
   trigger, which would mask real errors behind recursion.
7. **Determinism and batching mirror buildkite.** Cursor pagination is
   keyset-based (the documented `cursor` request param, looping until
   `has_next` is false), hence stable under concurrent tenant writes
   unlike offset paging. The whole window — every slice, every page — is
   fetched before the first batch is yielded (a failed page can never
   emit partial results), rows are sorted by `(time field, id)` —
   `(transaction_date, id)` or `(event_timestamp, audit_log_uuid)` — and
   emitted as `pa.RecordBatch.from_pylist(..., schema=spec.schema)`
   slices of 10,000 rows. No wall-clock time enters the pipeline: bounds
   come only from `ExtractWindow`; `expires_in` is unused because the
   token is fetched once per `extract()` call (zuora precedent).
8. **Config: `NavanSettings` (`pydantic-settings`) + constructor
   override.** Fields `client_id`, `client_secret`, `region` load from
   `BALT_NAVAN_CLIENT_ID`, `BALT_NAVAN_CLIENT_SECRET`,
   `BALT_NAVAN_REGION` (each field description names its variable;
   `region` defaults to `"US"`, accepting `"US"` or `"EU"` — an invalid
   value raises naming `BALT_NAVAN_REGION`). Explicit constructor
   arguments win; missing values raise naming the variable. `EU` selects
   token host `app-fra.navan.com` and adds the mandatory
   `X-ta-region=EU` header to every request (without it Navan returns
   500, so this is a correctness switch, not a preference).
9. **Authentication: client credentials once per extract.** `extract()`
   POSTs `grant_type=client_credentials&client_id=…&client_secret=…`
   (form-encoded, zuora's `_fetch_token` shape; **no `scope`
   parameter**, per Navan's explicit warning) to the region's
   `…/ta-auth/oauth/token`, validates `access_token` is a non-empty
   string (else `ValueError` naming the token endpoint), and sends
   `Authorization: Bearer <token>` on every data request. A 401 raises
   naming the endpoint (expired/invalid token); a 403 names the likely
   causes — company not authorized for Expense API access, missing
   credential scopes, or (for `audit_logs`) audit-log eligibility —
   per the API's status table. Token and HTTP failures chain to the
   original exception; connection-level failures raise `ConnectionError`
   preserving the cause.
10. **Rate limits: design around them, never retry in-process.**
    Requests are strictly sequential, pages default to 100 records
    (500 for `audit_logs` via its documented `size`), the date pre-filter
    narrows result sets, and one token request per extract avoids
    per-page token traffic. Navan publishes **no numeric rate limit** —
    only 429 = "Rate limit exceeded" and advice to monitor headers — so
    on 429 the connector raises an error that includes the response
    headers and `ta-request-uuid` verbatim, with **no automatic retry**
    (the house precedent: gong reports `Retry-After` without retrying;
    auth0/hubspot raise actionable 429s). The orchestrator re-runs the
    same window, which stays idempotent under Decision 7.
11. **Schema drift follows the buildkite rules exactly.** Each fetched
    page is checked before projection: a declared column absent from
    *every* record of a page raises naming stream and column with zero
    batches; a declared column missing from only some records emits NULL
    for those rows (JSON-absent ≡ SQL NULL), which is why every column
    except the keys is nullable. Undeclared source fields are dropped.
    `transaction_date` must be a `YYYY-MM-DD` string parsed to `date32`;
    `event_timestamp` must be an ISO-8601 string parsed to tz-aware UTC;
    a non-string or unparsable value raises naming the stream and
    column. A JSON `null` window time excludes the record (SQL NULL
    semantics, matching buildkite and valkey); a `null` on any other
    timestamp column emits NULL. `event_details` is flattened into
    dotted columns (`event_details.subject`, …) — the buildkite
    `pipeline.slug` precedent — never a nested struct.
12. **Declared columns stay inside the default field groups.**
    `transactions` declares only shared default fields (identity, dates,
    amounts, approval, vendor, reporting dimensions, `modified_timestamp`
    as informational), so the request needs no `include_field_group`;
    `audit_logs` declares its documented response fields plus the derived
    `event_date`. Both specs set `primary_key` (`id` /
    `audit_log_uuid`) for merge-capable loads and `partition_by` as in
    Decision 4; `StreamSpec`'s default `write_mode="overwrite_partition"`
    is kept.
13. **Tests fake the transport.** `tests/test_navan_connector.py`
    injects a canned transport implementing the token POST and paged GETs,
    covering the five mandated cases plus: query-string construction
    (`type` list, padded `transaction_date.from`/`.to`, `from`/`to`
    slices, `cursor`, `size=500` only where documented), boundary
    records (window start in, window end out; day-midnight semantics),
    cursor exhaustion, slicing across the 90-day and 30-day thresholds
    (every record emitted exactly once), token request shape
    (`grant_type`, absence of `scope`, region hosts/headers),
    constructor-over-env precedence, a 400 carrying Navan's `message`,
    and batch flush at `_BATCH_ROWS=2`. The contract gate registers a
    `_navan_contract_case` factory that sets the three `BALT_NAVAN_*`
    variables and monkeypatches the transport so the canonical
    `[2026-01-01T00:00Z, 2026-01-01T01:00Z)` window returns in-window
    records for both streams (a `transaction_date` of `2026-01-01` sits
    at that window's start instant), mirroring `_zuora_contract_case`.

## Risks / Trade-offs

- **Day-grained window field.** With `transaction_date` at UTC midnight,
  an hourly window only captures records whose day-midnight falls inside
  it — a full day's records land together in whichever window contains
  that midnight. Daily-aligned and unaligned windows are deterministic
  and never split a day's records; intraday scheduling simply assigns
  each day's expenses to its midnight-containing slice. Declaring the
  date as a `timestamp` instead would not change membership, only the
  rendered value; `date32` is chosen for data-contract honesty.
- **`transaction_date` mutability is assumed low, not proven.** Navan
  documents `modified_timestamp` as the modification time and describes
  `transaction_date` as the occurrence date; the guide also warns that
  updates can take up to 4 hours to appear. If Navan ever rewrites a
  record's `transaction_date`, the record would move to its new day's
  partition on the next full-window run — the same exposure every
  event-date-keyed connector has, accepted over mutable-time windows
  that drift on *every* run.
- **Lookback (~2 months), 93/31-day caps, and future `to` are server
  rules the connector cannot soften.** Windows older than Navan's
  lookback or `audit_logs` windows ending in the future fail with the
  API's 400 `message` surfaced verbatim — never silently truncated. Deep
  historical backfills are therefore unsupported by the upstream API
  itself; the README states this explicitly.
- **Undocumented `size` on transaction endpoints.** Passing it could
  400; omitting it accepts the documented default of 100 records per
  page — more pages, but correct. The connector omits it (Decision 7).
- **`audit_logs` eligibility (403) is account-gated.** Non-eligible
  tenants get an actionable 403 on that stream only; `transactions`
  remains usable, and `streams()` still lists both streams (eligibility
  is discovered at extract time, where the actionable error lives).
- **Pre-filter padding fetches up to two extra days per slice.** Wasted
  transfer is bounded and the client-side check discards those records;
  the alternative (trusting undocumented inclusiveness) risks silent
  boundary loss, which the zero-silent-loss rule outweighs.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/valkey).
- **No published numeric rate limit** means large windows may 429;
  the actionable error plus idempotent rerun is the house answer,
  accepted over in-process sleeping that would fight the orchestrator's
  own retry policy.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): a `bookings`/`trips` read
stream if Navan ever publishes one (today only the write
`POST /v1/trips` exists), a `users` stream if a timestamp field is ever
exposed, receipt-link extraction, and `include_field_group` opt-in
columns (`BOOKING`, `POLICY`, `ERP`) if declared schemas need them.
