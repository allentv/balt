# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, and deterministic
`(time, id)` batch order. The zuora connector is the closest in-repo
sibling: an OAuth bearer source whose `invoices` stream windows on an
`updatedDate` field and whose token POST + bearer GETs already run on the
stdlib transport. This connector follows that pattern for the Xero
Accounting API.

Driver facts verified against official sources:

- **Base URL and endpoints**: the Accounting API is served at
  `https://api.xero.com/api.xro/2.0` with `GET` list endpoints
  `/Invoices`, `/Contacts`, and `/Payments`; every call requires
  `Authorization: Bearer <access_token>`, the `xero-tenant-id` header
  (a missing/invalid tenant id returns 401), and should send
  `Accept: application/json` — the documented default response format is
  XML, so this header is what selects JSON (date quirks below)
  (https://developer.xero.com/documentation/api/accounting/invoices/,
  https://developer.xero.com/documentation/api/accounting/contacts/,
  https://developer.xero.com/documentation/api/accounting/payments/,
  https://developer.xero.com/documentation/guides/oauth2/token-types,
  https://xeroapi.github.io/xero-node/accounting/).
- **Scopes**: `getInvoices` and `getPayments` require
  `accounting.transactions.read`; `getContacts` requires
  `accounting.contacts.read` (OpenAPI `security` sections in
  https://github.com/XeroAPI/Xero-OpenAPI/blob/master/xero_accounting.yaml;
  scope table in https://xeroapi.github.io/xero-node/accounting/).
- **Paging**: list endpoints accept `page` and `pageSize`; "the default
  page size is 100, with a maximum of 1000 and a minimum of 1. If users
  set a value outside the supported range, we automatically adjust it to
  the nearest supported value"; paged requests return an envelope with a
  `pagination` object (`page`, `pageSize`, `pageCount`, `itemCount`) and
  the resource array (e.g. `"Invoices": [...]`); paged results are
  available on Invoices, Contacts, Payments, BankTransactions,
  ManualJournals, PurchaseOrders, Prepayments, Overpayments, and
  CreditNotes
  (https://developer.xero.com/documentation/api/accounting/requests-and-responses,
  https://developer.xero.com/documentation/best-practices/api-call-efficiencies/paging).
- **`where` filter**: query syntax is `?where={Property}{Operator}{Value}`
  with comparison operators, `AND`, and typed literals; the documented
  date literal is `DateTime(YYYY, MM, DD)`, and Xero's own incremental
  example is `/Invoices?where=UpdatedDateUTC>=DateTime(2024,01,01)` —
  shown as the *unoptimised* pattern next to the optimised
  `If-Modified-Since` header, which is lower-bound-only, one-second
  precise, and returns 304 when nothing changed; long `where` clauses can
  time out on large organisations
  (https://developer.xero.com/documentation/best-practices/api-call-efficiencies/filtering,
  https://developer.xero.com/documentation/api/efficient-data-retrieval,
  https://developer.xero.com/documentation/api/accounting/requests-and-responses).
- **Ordering**: the optimised ordering fields per endpoint are
  `InvoiceId`/`UpdatedDateUTC`/`Date` (Invoices), `PaymentId`/
  `UpdatedDateUTC`/`Date` (Payments), `ContactID`/`UpdatedDateUTC`/`Name`
  (Contacts); the **default order is `UpdatedDateUTC ASC, <id> ASC`** and
  the secondary id ordering "is applied by default … to ensure
  consistency across pages" when paginating
  (https://developer.xero.com/documentation/api/accounting/invoices/,
  https://developer.xero.com/documentation/api/accounting/payments/,
  https://developer.xero.com/documentation/api/accounting/contacts/).
- **Time fields**: every record carries `UpdatedDateUTC` ("last modified
  date"), serialised in Microsoft JSON date format
  `/Date(1503348544227+0000)/` (epoch milliseconds + offset), with
  ISO-8601 companions (`UpdatedDateUTCString`, `DateString`,
  `DueDateString`) on some endpoints; invoice document dates are
  `Date`/`DueDate` (day precision, editable on the invoice), payment
  `Date` is the settlement date (YYYY-MM-DD), and **contacts have no
  document or creation date at all** — `UpdatedDateUTC` is their only
  timestamp. Caveat documented by Xero: not every edit bumps
  `UpdatedDateUTC` (e.g. `DueDate`/`SentToContact` edits on partially
  paid transactions, contact `Balances`/`IsSupplier`/`IsCustomer`)
  (https://developer.xero.com/documentation/api/accounting/requests-and-responses,
  https://developer.xero.com/documentation/api/accounting/invoices/,
  https://developer.xero.com/documentation/api/accounting/payments/,
  https://developer.xero.com/documentation/api/accounting/contacts/).
- **Auth flow**: "Xero's API supports the authorization code grant type
  using the standard authorization code flow or the Proof Key for Code
  Exchange (PKCE) extension"; the standard flow "is suitable for web
  server applications that can securely store a client secret", PKCE
  "is required for applications like desktop and mobile apps that can't
  securely store a client secret", and SPAs are not supported; the
  client-credentials grant only reaches *non-tenanted* endpoints (or the
  paid Single Organisation App / Custom Connection scope)
  (https://developer.xero.com/documentation/guides/oauth2/overview,
  https://developer.xero.com/documentation/guides/oauth2/auth-flow,
  https://developer.xero.com/documentation/guides/oauth2/pkce-flow,
  https://developer.xero.com/documentation/guides/oauth2/client-credentials,
  https://developer.xero.com/faq/custom-integration).
- **Token endpoint**: refresh is
  `POST https://identity.xero.com/connect/token` with
  `Authorization: Basic base64(client_id:client_secret)`,
  `Content-Type: application/x-www-form-urlencoded`, and
  `grant_type=refresh_token&refresh_token=…`; the response contains a
  **new** `access_token` and a **new** `refresh_token` (rotation — "each
  time you refresh the token, you receive a new pair of access and
  refresh tokens. The previous refresh token is then invalid", with only
  a 30-minute grace window for lost responses); access tokens live 30
  minutes, unused refresh tokens expire after 60 days
  (https://developer.xero.com/documentation/guides/oauth2/token-types,
  https://developer.xero.com/documentation/best-practices/data-integrity/managing-tokens,
  https://developer.xero.com/faq/oauth2).
- **Rate limits** (per tenant/organisation): concurrent limit 5 calls in
  progress, minute limit 60 calls per minute, daily limit 1,000
  (Starter) or 5,000 (paid plans), app-wide 10,000/minute; exceeding a
  limit returns HTTP 429 with `X-Rate-Limit-Problem` (which limit) and,
  for minute/daily, `Retry-After` (seconds); responses carry
  `X-MinLimit-Remaining`/`X-DayLimit-Remaining` usage headers
  (https://developer.xero.com/documentation/guides/oauth2/limits,
  https://developer.xero.com/faq/limits).
- **Payload shapes**: invoice objects carry `InvoiceID`,
  `InvoiceNumber`, `Type` (`ACCREC`/`ACCPAY`/…), `Status`
  (`DRAFT`/`SUBMITTED`/`AUTHORISED`/`PAID`/`VOIDED`/`DELETED`),
  `Date`+`DateString`, `DueDate`+`DueDateString`, `CurrencyCode`,
  `AmountDue` (amounts documented as decimal strings such as `"2025.00"`),
  and a summary `Contact` with `ContactID`/`Name`; payment objects carry
  `PaymentID`, `Date`, `Amount`, `Reference`, `IsReconciled`, `Status`,
  `PaymentType`, `UpdatedDateUTC`; contact objects carry `ContactID`,
  `ContactStatus` (`ACTIVE`/`ARCHIVED`/`GDPRREQUEST`), `Name`,
  `EmailAddress`, `IsSupplier`, `IsCustomer`, `DefaultCurrency`
  (same three endpoint pages, plus
  https://github.com/XeroAPI/Xero-OpenAPI/blob/master/xero_accounting.yaml).

## Goals / Non-Goals

**Goals:**

- An `XeroConnector` with `name = "xero"` exposing the fixed `invoices`,
  `contacts`, and `payments` streams, behaviorally isomorphic to the
  buildkite/zuora obligations (same error wording shape, same zero-batch
  drift guarantee, same deterministic batching).
- Half-open UTC windows on `UpdatedDateUTC` with an exact client-side
  re-check and deterministic `(UpdatedDateUTC, id)` batch order, so
  reruns over an unchanged organisation are byte-identical.
- Refresh-token authentication configured through `BALT_XERO_*`
  environment variables with constructor-first precedence, rotation
  persisted safely, stdlib-only HTTP behind an injectable transport seam
  so tests need no network.
- The five mandated test cases plus pagination, query-string,
  token-refresh, and 429 coverage, all with a mocked transport; a
  `tests/contract_cases/xero.py` entry in the contract gate; package README + CHANGELOG.

**Non-Goals:**

- No third-party Xero SDK (`xero-python` on PyPI) and therefore no
  `balt-etl[xero]` extra — the house rule (AGENTS.md, ADR 0003) keeps
  the HTTP transport standard-library only, and OAuth bearer GETs need no
  SDK (zuora already proves the shape).
- No writes of any kind: the connector issues only `GET` against the
  Accounting API (the token POST goes to `identity.xero.com` only), so
  read scopes plus `offline_access` suffice and nothing can mutate the
  ledger.
- No interactive authorization inside the connector: the one-time
  browser authorization code flow happens once per tenant during
  operator setup; the connector only consumes the refresh token it
  leaves behind.
- No `BankTransactions`, `ManualJournals`, `CreditNotes`,
  `PurchaseOrders`, `Prepayments`, or `Overpayments` streams in this
  change (all paged and verifiable — follow-ups), no reports API, no
  webhooks, no `If-Modified-Since` incremental-state bookkeeping, no
  `summaryOnly` tuning, no tenant auto-discovery via
  `GET /connections` (the tenant id is configured explicitly).
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift; valkey design Decision 7).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/xero/` folder with `__init__.py` re-exporting
   `XeroConnector`, `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Xero list endpoints
   return documented fixed objects, so streams are declared once as
   module-level frozen `StreamSpec` constants in `schemas.py` — the
   postgres/buildkite pattern named in AGENTS.md.
2. **Three streams: `invoices`, `contacts`, `payments`.** All three are
   paged endpoints with `UpdatedDateUTC` on every record, verified field
   lists, and real pipeline value (AR/AP analytics, dimension tables,
   cash application). `BankTransactions` and the remaining paged
   resources are deferred (Non-Goals) to keep the first slice verifiable
   end to end. Declared columns per stream (all nullable, `tz="UTC"` on
   timestamps, `event_date` derived):
   `invoices` — `invoice_id`, `invoice_number`, `type`, `status`,
   `invoice_date` (date32 from `DateString`), `due_date` (date32 from
   `DueDateString`), `currency_code`, `subtotal`, `total`, `total_tax`,
   `amount_paid`, `amount_due`, `contact_id`, `contact_name`,
   `updated_date_utc`, `event_date`; `contacts` — `contact_id`,
   `contact_status`, `name`, `email_address`, `is_supplier`,
   `is_customer`, `default_currency`, `updated_date_utc`, `event_date`;
   `payments` — `payment_id`, `payment_date` (date32), `amount`,
   `reference`, `status`, `payment_type`, `is_reconciled`,
   `updated_date_utc`, `event_date`. Primary keys `invoice_id`,
   `contact_id`, `payment_id`; `partition_by=("event_date",)` with the
   default `overwrite_partition` mode so retries/backfills stay
   idempotent.
3. **Windows key on `UpdatedDateUTC` for every stream — mutable by
   design, justified per stream.** `invoices`: the document date
   `InvoiceDate`/`Date` is editable and routinely backdated, and
   windowing on it would silently miss status/payment changes to
   historical invoices (the common accounting-ETL case); Xero itself
   positions `UpdatedDateUTC` as the incremental-sync key.
   `payments`: `Date` is the settlement date and payments are corrected
   by edits/reconciliation long after posting, so corrections must
   re-enter a window; `contacts`: there is **no** document or creation
   date — `UpdatedDateUTC` is the only windowable field (verified
   above). The price is that a record mutated during a run can move
   between pages; this is contained by the API's default
   `UpdatedDateUTC ASC, <id> ASC` order ("ensures consistency across
   pages"), the authoritative client-side re-check, and the final
   client sort — reruns against an *unchanged* organisation are
   identical, which is the house idempotency contract. Document dates
   are still projected as columns; they are just not window keys.
4. **Server-side `where` pre-filter widened by one day per side;
   client-side half-open check is authoritative.** Each request carries
   `where=UpdatedDateUTC>=DateTime(y1, m1, d1) and UpdatedDateUTC<DateTime(y2, m2, d2)`
   with `DateTime(…)` day literals floored from `window.start` and
   ceiled from `window.end`, then minus/plus one calendar day. The
   extra day per side absorbs the undocumented timezone interpretation
   of the `DateTime(…)` literal: over-inclusion is harmless because
   every record is re-tested exactly against `start <= t < end`
   client-side, while under-inclusion (silently dropped records) cannot
   occur. This uses only the documented `DateTime(YYYY, MM, DD)` form —
   the time-of-day `DateTime.Parse("…")` variant is community-proven
   but undocumented, so correctness never depends on it. The
   `If-Modified-Since` header was considered and rejected: it is
   lower-bound-only and second-precise, so it cannot express
   `[start, end)` on its own, and its 304 semantics solve a
   stateful-sync problem this stateless window contract does not have.
5. **Deterministic pagination: explicit `page`/`pageSize=100`, default
   order, no `order` parameter, full materialization before the first
   batch.** Requests are `page=1,2,…` with explicit `pageSize=100`
   (the documented default; bounds memory and request count under the
   60/min cap). The connector deliberately does **not** send `order=`:
   the documented default already is `UpdatedDateUTC ASC, <id> ASC`
   with page-consistency guarantees, and naming only `UpdatedDateUTC`
   could drop the id tie-breaker that makes ordering deterministic when
   timestamps collide. Termination: stop after a short page
   (`len < pageSize`) or when `pagination.page` reaches
   `pagination.pageCount`; the envelope must be valid JSON with a
   `pagination` object (missing/invalid → error naming the endpoint,
   zero batches), while a valid envelope lacking the resource key is an
   empty page. All rows are collected before the first batch is yielded
   (a failed page can never emit partial results), then sorted by
   `(updated_date_utc, id)` and emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. **No midpoint window split** (the buildkite/
   auth0 recovery for Auth0's 1,000-result cap): Xero's paging is
   unbounded — `pageCount`/`itemCount` just grow — so there is no cap to
   recover from, only the timeout risk noted in Risks.
6. **Auth: standard authorization code grant lineage with refresh
   token, not PKCE, not client credentials.** balt is a server-side
   extractor that can securely store a client secret — exactly the
   client Xero's docs point at the standard flow for. PKCE exists for
   native clients that *cannot* keep a secret (and SPAs are
   unsupported), so it would only weaken the credential model; the
   client-credentials grant reaches only non-tenanted endpoints (or the
   paid Single Organisation App / Custom Connection scope), so it cannot
   serve the general multi-tenant case. Operationally: the operator runs
   the one-time browser authorization (scopes
   `accounting.transactions.read accounting.contacts.read offline_access`)
   during setup; each `extract()` then POSTs
   `grant_type=refresh_token` with HTTP Basic
   `base64(client_id:client_secret)` to
   `https://identity.xero.com/connect/token`, validates `access_token`
   is a non-empty string (else `ValueError` naming the token endpoint),
   and sends `Authorization: Bearer` + `Xero-Tenant-Id` on every data
   request. Token and HTTP failures chain to the original exception;
   connection-level failures raise `ConnectionError` preserving the
   cause.
7. **Refresh-token rotation is persisted to a file, never discarded.**
   Xero invalidates the presented refresh token on every successful
   refresh (30-minute grace only), so an env-var-only refresh token
   would work exactly once and strand the next run with
   `invalid_grant`. Therefore `BALT_XERO_REFRESH_TOKEN_FILE` points at
   a file holding the current refresh token; after each successful
   refresh the connector overwrites it with the rotated token via a
   temp file + `os.replace` (atomic on POSIX, mode 0600), keeping the
   response's `refresh_token` when present and the previous file value
   when the response omits it. A purely inline
   `BALT_XERO_REFRESH_TOKEN` variable was rejected as a configuration
   surface for exactly this reason; the file *is* the contract. The
   60-day idle expiry is an operational README note (refresh at least
   every 60 days or the user must re-authorize), not something the
   connector polls a clock for.
8. **No wall-clock anywhere in the pipeline.** `expires_in` from the
   token response is deliberately unused (one refresh per `extract()`
   call, zuora precedent); all window bounds come only from
   `ExtractWindow`; `event_date` is derived from each record's
   `UpdatedDateUTC`, never from `now()`.
9. **Config: `XeroSettings` (`pydantic-settings`) + constructor
   override.** Fields `client_id`, `client_secret`, `tenant_id`,
   `refresh_token_file` load from `BALT_XERO_CLIENT_ID`,
   `BALT_XERO_CLIENT_SECRET`, `BALT_XERO_TENANT_ID`,
   `BALT_XERO_REFRESH_TOKEN_FILE` (each field description names its
   variable; the zuora `_SETTING_HINTS`/`_settings_error` pattern
   appends the env var name to validation errors); explicit constructor
   arguments win; missing values raise naming the variable. Base URLs
   are constants (`https://api.xero.com/api.xro/2.0`,
   `https://identity.xero.com/connect/token`) — the connector is
   destination-agnostic about *where* results are written, but the
   source host is Xero's fixed public API.
10. **Rate limits: design around them, never retry in-process.**
    Requests are strictly sequential (the concurrent limit is 5 — we use
    1), `pageSize=100` plus the `where` pre-filter minimise request
    count, and one token refresh per extract avoids per-page token
    traffic. On HTTP 429 the connector raises an error that includes
    `X-Rate-Limit-Problem`, `Retry-After`, and `X-MinLimit-Remaining`
    verbatim, with **no automatic retry and no sleeping** — the house
    precedent (gong reports `Retry-After` without retrying; auth0/hubspot
    raise actionable 429s). The orchestrator re-runs the same window,
    which stays idempotent under Decision 5, so a retry is safe at
    exactly the layer that already owns backoff.
11. **Schema drift follows the buildkite/zuora rules exactly.** Each
    fetched page is checked before projection: a declared column absent
    from *every* record of a page raises naming stream and column with
    zero batches; a declared column missing from only some records emits
    NULL for those rows (JSON-absent ≡ SQL NULL), which is why every
    column is nullable. Undeclared source fields are dropped (including
    `LineItems`, `Warnings`, envelope metadata). The window time
    `updated_date_utc` parses the documented MSJSON form
    `/Date(<epoch-ms><±zzzz>)/` to a tz-aware UTC instant — a
    non-string or unparsable value raises naming the stream and column;
    a JSON `null` window time excludes the record (SQL NULL semantics).
    Document dates accept the `YYYY-MM-DD` companions (`DateString`,
    `DueDateString`) and the MSJSON date form; amounts accept JSON
    numbers or numeric strings (Xero documents `"2025.00"`); booleans
    are checked per their declared Arrow type. `event_date` is derived
    from `updated_date_utc` so `overwrite_partition` stays idempotent.
12. **Tests fake the transport and the token file.**
    `tests/test_xero_connector.py` injects a canned transport
    implementing the token POST and paged GETs, covering the five
    mandated cases plus: query-string construction (`where` widening and
    `DateTime(…)` literals, `page`, `pageSize`), boundary records,
    short-page and `pageCount` termination, malformed-envelope failure,
    refresh request shape (Basic auth, `grant_type=refresh_token`),
    rotation persistence into a `tmp_path` token file,
    constructor-over-env precedence, 429 header surfacing, and batch
    flush at `_BATCH_ROWS = 2`. The contract gate registers a contract-case module that sets the four `BALT_XERO_*`
    variables, writes a token file, and monkeypatches the transport
    seam, mirroring `tests/contract_cases/zuora.py`.

## Risks / Trade-offs

- **`where` on `UpdatedDateUTC` is Xero's documented *unoptimised*
  filter** and long-running queries can time out on very large
  organisations. Mitigations: the pre-filter is simple (two comparisons
  joined by `and`, no `or`), pages are sequential, and a timeout/5xx
  surfaces as an actionable error with no truncation — the orchestrator's
  idempotent rerun is the retry layer. The one-day widening adds at most
  two boundary days of records per request, traded for immunity to the
  `DateTime(…)` timezone ambiguity (Decision 4).
- **Not every edit bumps `UpdatedDateUTC`** (documented Xero caveat:
  `DueDate`/`SentToContact` edits on partially paid transactions,
  contact `Balances`/`IsSupplier`/`IsCustomer`). Change-data-capture
  windows built on `UpdatedDateUTC` can therefore miss those specific
  edits; this is a source-platform limitation recorded in the README,
  not something the connector can detect. Full re-snapshots of the
  (bounded) contact dimension remain available via narrow-to-wide window
  backfills.
- **Refresh-token file concurrency.** Two extractors refreshing the same
  file simultaneously can each receive a different rotated token
  (last-write-wins via atomic replace; the loser's token dies after the
  30-minute grace). The README documents a single-writer-per-tenant
  rule; adding locking would be speculative for a batch tool whose
  orchestrator already serialises runs.
- **60-day idle refresh expiry** means an infrequently scheduled
  pipeline (gap > 60 days) needs re-authorization; the connector reports
  the token endpoint's `invalid_grant` body verbatim (naming the
  refresh-token file) rather than attempting interactive recovery it
  cannot perform.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/zuora). `pageSize=100` bounds per-request
  payloads rather than total memory.
- **Page-level column presence** means a page where every payment lacks,
  say, `reference` raises a drift error; that is the mandated zero-batch
  drift guarantee working as specified, and declared columns were chosen
  to be near-universal for their stream (verified field lists; optional
  source fields like `CurrencyRate` were left out).
- **Mutable window key** means records edited *during* a run may be
  missed by that run (their `UpdatedDateUTC` moved past the window
  end) but reappear in the next window; this is inherent to
  updated-at CDC and is exactly how the deterministic-order and rerun
  guarantees compose.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): additional paged streams
(`banktransactions`, `creditnotes`, `manualjournals`,
`purchaseorders`), a `summaryOnly=true` payload trim, and an
`If-Modified-Since`-driven stateful mode if a state store ever becomes
part of the house contract.
