# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The archived
`salesforce` connector is the house template for sObject-style REST
sources: a caller-supplied stream-name → object binding map, one fixed
generic record schema in `schemas.py`, a constructor-over-environment
`pydantic-settings` `BaseSettings` class, second-precision window literals
with an exact client-side re-check, and contract tests via
`balt.testing.assert_connector_contract`; the archived `hubspot` connector
provides the house precedent for splitting windows around a server-side
record cap. Core dependencies are pyarrow and pydantic-settings, so HTTP
comes from the standard library behind an injectable `transport=` seam.

Endpoint facts verified against Zoho's docs (2026-12-26):

- Records are read from `{api-domain}/crm/{version}/{module_api_name}` and
  the criteria search from
  `{api-domain}/crm/{version}/{module_api_name}/search?criteria=...`;
  criteria take the form `(({field}:{operator}:{value})and/or...)` with up
  to 10 conditions, and datetime fields support `greater_equal`,
  `greater_than`, `less_equal`, `less_than`, `between`, `in`, `equals`,
  `not_equal` —
  https://www.zoho.com/crm/developer/docs/api/v8/search-records.html and
  https://help.zoho.com/portal/en/community/topic/kaizen-178-filters-criteria-in-zoho-crm-apis
- Values containing `:`, `+`, `(`, `)`, `,` must be escaped and
  percent-encoded (`%3A`, `%2B`, `%2C`, `\(`/`\)` → `%5C%28`), and
  datetime values are ISO 8601 with a timezone offset —
  https://help.zoho.com/portal/en/community/topic/kaizen-82-search-records-api-v4
- List and search share `page`/`per_page` (**max 200 per page**) and
  `sort_by` (`id`, `Created_Time`, `Modified_Time`) with `sort_order`
  `asc`/`desc`; the search endpoint is capped at **2,000 records per
  search** (`400 LIMIT_REACHED` beyond), search values need ≥2 characters,
  and `approved` (default `true`) / `converted` (default `false`) filters
  silently hide records unless set to `both` —
  https://www.zoho.com/crm/developer/docs/api/v8/get-records.html, search
  doc above, and the 204/approved troubleshooting page
  https://help.zoho.com/portal/en/kb/crm/troubleshooting/articles/troubleshooting-developer-hub-in-zoho-crm
- A successful search with zero matches returns **HTTP 204 No Content**
  with an empty body —
  https://www.zoho.com/crm/developer/docs/api/v8/status-codes.html
- Auth is the `Authorization: Zoho-oauthtoken <access_token>` header; the
  token exchange response returns the account's `api_domain`, which is the
  value to call — https://www.zoho.com/crm/developer/docs/api/v8/access-refresh.html
- Each datacenter serves its own API domain: US
  `https://www.zohoapis.com`, EU `https://www.zohoapis.eu`, IN
  `https://www.zohoapis.in`, AU `https://www.zohoapis.com.au`, JP
  `https://www.zohoapis.jp` (CN `https://www.zohoapis.com.cn`), with
  matching per-DC accounts servers for token exchange —
  https://www.zoho.com/crm/developer/docs/api/v8/multi-dc.html
- Failures come back as HTTP status plus JSON carrying a `code` and
  `message` (e.g. `INVALID_QUERY`, `INVALID_AUTHORIZATION`,
  `NO_PERMISSION`, `LIMIT_REACHED`) — status-codes doc above.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream per caller-bound module (launch set: `leads`,
  `contacts`), exact half-open `[start, end)` selection on
  `Modified_Time`/`Created_Time`, deterministic ascending order, full page
  pagination, and correct results even past the 2,000-record search cap.
- Regional datacenter support through one configurable API domain.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- OAuth token generation/refresh (the per-DC accounts-server flows) — the
  connector consumes a token minted outside; only the token and API
  domain are used.
- COQL (the SOQL-like query API), the Bulk Read/API 9000 endpoints, record
  writes, custom-field discovery, `If-Modified-Since` delta reads, and
  automatic retry on rate limiting — all outside this change.
- Module field lists beyond the fixed generic schema (email, stage, …) —
  each future field is a deliberate schema change, not introspection.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"data": [...], "info": {...}}` payloads and 204 responses).
   Alternatives: `requests`/`httpx` — rejected (the core dependency rule
   allows no HTTP libraries); the Zoho SDK — rejected (none needed, so
   ADR 0003's optional-extra mechanism stays unused); monkeypatching
   urllib — rejected (brittle).
2. **Salesforce-style binding map over one fixed generic schema.** The
   constructor takes `modules={"<stream-name>": "<module API name>"}`
   (e.g. `{"leads": "Leads", "contacts": "Contacts"}`); every module
   exposes the system fields `Id`, `Created_Time`, and `Modified_Time`, so
   `schemas.py` declares a single `ZOHO_RECORD_SCHEMA` (`id` as string —
   the API's numeric record id normalized — `created_time`/`modified_time`
   tz="UTC" timestamps, derived `event_date` date32) and a
   `records_stream_spec(name)` factory with `partition_by=("event_date",)`
   and the default `overwrite_partition` write mode. Alternatives: a fixed
   single stream (hubspot style) — rejected: module API names are
   instance-configurable (including custom modules), so a map is the
   honest interface; fully caller-declared schemas (neo4j style) —
   rejected: the generic system-field schema is the connector's contract.
3. **Window binding through the criteria search.** The request is
   `GET {api-domain}/crm/v8/{module}/search?criteria=(({date_field}:greater_equal:{floor(start)})and({date_field}:less_than:{ceil(end)}))`
   with `per_page=200`, `page`, `sort_by={date_field}`, `sort_order=asc`,
   `approved=both`, `converted=both`. Literals are ISO 8601 in UTC with
   `+00:00` percent-encoded (`%2B00:00`), floored/ceiled to whole seconds
   so the server can only over-select; `greater_equal`/`less_than` are
   verified datetime comparators, and each record's parsed offset
   timestamp is converted to UTC and re-checked against exact
   `[start, end)` during batch construction (salesforce Decision 3).
   `date_field` is a constructor argument restricted to the allowlist
   `Modified_Time` (default — the incremental key) and `Created_Time`.
   `approved=both`/`converted=both` are mandatory because their documented
   defaults hide unapproved and converted records (troubleshooting doc).
   Alternative: the Get Records endpoint with no server-side filter —
   rejected: it would scan the whole module; COQL — rejected: a second
   query dialect with its own pagination limits that would need the same
   cap handling, while criteria search is the documented search path.
4. **2,000-record cap handled by window bisection (hubspot precedent).**
   Pages are followed with `page`/`per_page` until a short page (or an
   empty 204) ends the search. When any page answers `400 LIMIT_REACHED`,
   the current sub-window is split at its whole-second midpoint into
   `[start, mid)` and `[mid, end)` and each half is searched recursively
   with the same cap check; splits are half-open so sub-windows neither
   overlap nor leave gaps. Recursion stops when a sub-search completes;
   a window that can no longer shrink (`end − start ≤ 1s`) while still
   capped raises an actionable error instead of truncating. Records
   collected across pages and sub-windows are deduplicated by `id` (first
   occurrence wins) to absorb boundary duplicates under literal
   truncation. Alternative: surface "refine your window" and fail —
   rejected: a busy day on a large instance legitimately exceeds 2,000
   records, and the connector's contract is complete extraction.
5. **Buffer, exact-filter, sort, batch.** Rows from all pages and
   sub-windows are re-checked against `[start, end)` (keep `== start`,
   drop `== end`), sorted by `(date field, id)` ascending — the server's
   single-field `sort_by` leaves timestamp ties unordered, so the `id`
   tie-break is client-side — and emitted as `pa.RecordBatch` slices of
   `_BATCH_ROWS = 10_000` (postgres). Buffering the window (bounded by
   orchestrator window slicing) buys the deterministic total order, the
   dedupe, and the zero-batch guarantees.
6. **Spec-driven projection and identifier validation.** Only the declared
   columns drive what is read: a 200 payload missing a declared field
   raises naming stream and field before any batch; undeclared response
   fields (custom fields, `Owner`, `Created_By`, …) are dropped, never
   read. `event_date` is derived from the configured date field so
   partitioning matches the window key. The module API name is
   interpolated into the path and the date field into the criteria, so
   the module name MUST match `^[A-Za-z][A-Za-z0-9_]*$` (allowing custom
   module API names) and the date field MUST be on the allowlist before
   any request; violations raise naming the value (salesforce Decision 4).
7. **Auth, config, and the multi-DC story.** Constructor `api_domain` →
   `BALT_ZOHO_API_DOMAIN` → default `https://www.zohoapis.com`; constructor
   `access_token` → `BALT_ZOHO_ACCESS_TOKEN` → missing value raises naming
   the variable. Every request sends `Authorization: Zoho-oauthtoken
   <token>` against `{api-domain}/crm/v8/...`; the README documents that
   the account's DC comes from the token exchange's `api_domain` field (or
   the OAuth `location` parameter) and that EU/IN/AU/JP/SA/CN accounts set
   `BALT_ZOHO_API_DOMAIN` accordingly, with sandbox/developer
   environments using their `sandbox.`/`developer.` prefixed domains.
   Alternative: deriving the DC from the token — rejected: the token does
   not encode it; in-connector OAuth — rejected for the salesforce/hubspot
   reason (secrets and refresh belong to the orchestrator).
8. **Package layout.** `src/balt/connectors/zoho/` keeps `__init__.py`
   import-only (re-exports `ZohoConnector` and the `StreamSpec` factory);
   `schemas.py` holds the fixed record schema, `connector.py` holds
   transport, settings, criteria construction and encoding, pagination,
   bisection, dedupe/order, and error handling, `README.md` documents the
   endpoint, the multi-DC domain table, auth, environment variables,
   stream-to-module binding, and a usage example, and `CHANGELOG.md`
   tracks connector revisions.
9. **Tests fake the transport at one seam.** `tests/test_zoho_connector.py`
   injects a fake transport recording every URL and header. The five
   mandated cases run through `assert_connector_contract`; extras cover
   criteria encoding (encoded `:`/`+`, floored start, ceiled end, both
   comparators), `approved=both`/`converted=both`, page pagination and the
   204 empty response, cap bisection (a window forced over 2,000 records
   → split searches, each ≤2,000; unsplittable → actionable error),
   boundary records, identifier/allowlist validation before any request,
   config precedence, default vs. regional domain selection, drift (extra
   response field unchanged; declared field missing raises with zero
   batches), `(date field, id)` ordering under tied timestamps, and
   batching at `_BATCH_ROWS = 2`. The contract gate registers a
   `_zoho_contract_case` factory in `_FACTORIES` of
   `tests/test_connector_contract_gate.py`, injecting the same fake.

## Risks / Trade-offs

- [Search-index lag: a just-written record may not be searchable for
  seconds (documented 204 cause)] → windows are expected to be
  historical/UTC-day aligned by the orchestrator, so lag has passed before
  a window is extracted; noted in the README.
- [2,000-record cap bisection issues many small searches on dense
  windows] → bounded by log₂(window span) recursion depth; the 10-criteria
  and 200-per-page limits are per-request and unaffected; `LIMIT_REACHED`
  on an unsplittable window surfaces as an actionable error rather than
  silent loss.
- [`approved`/`converted` defaults would hide records] → always sent as
  `both` (Decision 3); a test asserts both parameters.
- [Wrong datacenter domain fails every request] → the default covers US
  accounts with zero config, the README's DC table and the token
  exchange's `api_domain` field make the right value discoverable, and
  auth failures raise with the API's error code.
- [Single-field `sort_by` lets equal timestamps interleave differently
  page-to-page] → client-side `(date field, id)` sort restores a total
  order; idempotent reruns stay identical.
- [Buffered window in memory] → same trade-off as salesforce/hubspot;
  bounded by orchestrator window slicing; Arrow-side sorting keeps Python
  dicts out of the loop.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to
  UTC days.
- [Rate limiting has no automatic retry] → an actionable error instead of
  hidden backoff; retry policy belongs to the orchestrator (consistent
  with the other HTTP connectors).

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.
Archive after implementation so `openspec/specs/connectors/zoho/` receives
the delta.

## Open Questions

None — endpoint, criteria encoding, cap handling, multi-DC configuration,
and config shape are settled above.
