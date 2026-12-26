# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: module-level fixed `StreamSpec`
constants in `schemas.py`, spec-driven projection, constructor-over-
environment config via `pydantic-settings`, deterministic ordering, and
contract tests via `balt.testing.assert_connector_contract`. The archived
`facebook_ads` change is the closest HTTP-SaaS precedent (stdlib
`urllib` transport with an injectable seam, daily-granularity rows with an
exact client-side half-open filter). Core dependencies are pyarrow and
pydantic-settings, so HTTP still comes from the standard library; the only
new dependency is the optional extra below.

Endpoint and auth facts verified against Apple's docs (2026-12-26):

- `GET https://api.appstoreconnect.apple.com/v1/salesReports` downloads
  Sales and Trends reports filtered entirely by query parameters:
  `filter[frequency]`, `filter[reportType]`, `filter[reportSubType]`,
  `filter[vendorNumber]` (required), plus `filter[reportDate]` (`YYYY-MM-DD`)
  and `filter[version]` — with the allowed combinations
  `SALES|SUMMARY|DAILY|1_0` and `SUBSCRIPTION|SUMMARY|DAILY|1_3`
  (developer.apple.com/documentation/appstoreconnectapi/get-v1-salesreports).
  The body is a gzipped TSV whose first line is the column-header row; the
  field tables are published at
  developer.apple.com/help/app-store-connect/reference/reporting/summary-sales-report/
  (Summary Sales Report, version 1_3 layout) — community parsers and the
  go-apple-sdk confirm "the first line contains the column headers".
- A `404` for a requested `reportDate` means no report exists for that date
  (no transactions that day, or Apple has not processed it yet) — treat as
  an empty day (revenuehog.dev/guides/app-store-sales-reports-api).
  Daily reports publish after midnight Pacific (same source; Apple's
  reporting availability pages corroborate next-day availability).
- JWT auth (developer.apple.com/documentation/appstoreconnectapi/
  generating_tokens_for_the_app_store_connect_api and Apple's WWDC 2018
  session 303): ES256-signed token, header carries `kid`, payload carries
  `iss` (issuer ID), `iat`, `exp` — at most 1200 seconds (20 minutes) in the
  future — and `aud = appstoreconnect-v1`, signed with the account's `.p8`
  private key downloaded once from Users and Access → Integrations.
- The `INSTALLS` report type is deprecated as of November 4, 2026 (note on
  the salesReports page), so it is out of scope; `SUBSCRIPTION` version
  `1_2` is no longer downloadable (same page).

## Goals / Non-Goals

**Goals:**

- A `AppStoreConnectConnector` with `name = "app_store_connect"` exposing
  two fixed-schema daily-report streams with exact half-open window
  semantics, deterministic order, and zero-batch failure guarantees.
- JWT minting inside the connector (20-minute tokens cannot be pre-minted
  by a nightly orchestrator), behind the optional `app-store-connect` extra
  per ADR 0003.
- Tests green with HTTP and token signing fully faked (a pinned test
  ES256 key, no network).

**Non-Goals:**

- The Analytics Reports API (`/v1/analyticsReportRequests`) and its
  request → instance → download-file async lifecycle; Sandbox (JWT) APIs;
  App metadata, build, or user management reads.
- Weekly/monthly/yearly frequencies, DETAILED subtypes, or the deprecated
  `INSTALLS` report — DAILY only, two report configurations only.
- Token acquisition/refresh outside extract (Apple has no refresh flow;
  tokens are minted, not exchanged), rate-limit retry/backoff (the
  orchestrator retries; loads are idempotent via `overwrite_partition`).
- A shared base class or helpers shared with any other connector — the
  protocol is structural (Decision 9).

## Decisions

1. **Package layout follows the postgres/facebook_ads pattern**: a new
   `src/balt/connectors/app_store_connect/` folder with `__init__.py`
   re-exporting `AppStoreConnectConnector` and the declared `StreamSpec`s,
   `schemas.py` holding the two module-level fixed schemas, `connector.py`
   holding transport, JWT minting, window mapping, TSV parsing,
   projection, ordering, and error handling, plus `README.md` and
   `CHANGELOG.md`. Fixed house schemas fit: the two report configurations
   have stable, documented column sets (unlike kafka's arbitrary topics).
2. **Endpoint: the Sales Reports endpoint, not the Analytics Reports API.**
   `/v1/salesReports` is synchronous, one GET per report day, and carries
   the revenue/subscription numbers this connector exists for; the
   Analytics Reports API requires creating report requests, polling
   instances, and downloading files — a three-step async state machine and
   a second quota model for no additional stream. As of the change date the
   Summary Sales Report remains available (Apple's reports availability
   pages; the only deprecated type is `INSTALLS`).
3. **JWT minting with the optional extra `app-store-connect =
   ["pyjwt[crypto]>=2.8"]`.** ES256 signing requires ECDSA over P-256,
   which the standard library cannot do. Alternatives: hand-rolled ECDSA
   in pure Python (rejected: cryptographic code in an ETL connector),
   requiring `cryptography` and hand-encoding the JWT (rejected: same
   dependency with more code), requiring a pre-minted static token
   (rejected: `exp ≤ 20 minutes` makes tokens stale between scheduling and
   extract), minting outside the connector like facebook_ads' access token
   (rejected for the same expiry reason — there is no token endpoint to
   call later, and a scheduled task that mints 20 minutes ahead loses that
   race on retries). The import is lazy inside the minting function with
   `ImportError` naming `balt-etl[app-store-connect]` (ADR 0003); the
   extra is declared in `[project.optional-dependencies]`, `all`, and
   `dev`. The private key is read from `BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH`
   at extract time — key material never lives in an environment variable
   value or in the repo. **Material assumption:** an organization API key
   (issuer ID present) is configured; personal keys use a different payload
   shape and are out of scope.
4. **Window mapping: one request per UTC calendar day intersecting the
   window, exact half-open filter client-side.** `extract()` computes the
   set of dates from `window.start`/`window.end` alone (never wall clock),
   issues `GET /v1/salesReports?filter[reportDate]=<date>&filter[frequency]=DAILY&...`
   per date with bracketed parameter names URL-encoded and
   `Accept: application/a-gzip`, decompresses gzip (sniffing the `1f 8b`
   magic rather than trusting headers), and parses the TSV. Server-side the
   date bound is inclusive; the client-side check then keeps a row iff the
   UTC midnight of its `Begin Date` day is in `[start, end)` — so the end
   boundary day is fetched but excluded, matching the house half-open rule.
   Because report rows are daily (no sub-day rows exist), a window starting
   mid-day excludes that day's row and a fully sub-day window yields zero
   rows; windows are expected to align to UTC days (same trade-off the
   facebook_ads design accepts). A `404` skips the date as "not yet
   published / no transactions" (Decision 5 handles the aggregation);
   requests for dates are sequential and bounded by window length (one
   request per day per stream).
5. **Buffer-then-emit across all dates.** `extract()` is a plain function,
   not a generator: all requested dates are fetched and parsed into a row
   list before any batch exists, then rows are sorted and sliced into
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` batches of
   `_BATCH_ROWS = 10_000`. A non-404 HTTP failure, a JSON error body, or a
   TSV parse failure on any date aborts with zero batches, so a partial
   multi-day window is never emitted. The 404-for-empty-date path is the
   single exception: it contributes zero rows, not an error.
6. **Projection by header label, not column position.** Apple appends
   columns over report versions (the 1_0 and 1_3 layouts already differ),
   and the TSV header row names each column; parsing uses
   `csv.DictReader(delimiter="\t")` over the decompressed payload keyed by
   the header labels, reading only the stream's declared columns. A header
   lacking a declared column raises naming stream/column before any batch;
   undeclared labels are dropped. Coercions: `Begin Date`/`End Date` are
   `MM/DD/YYYY` → the `report_date` date32 column is parsed from
   `Begin Date` (for DAILY rows begin == end == the report day);
   `Units`, `Developer Proceeds`, `Customer Price` are documented
   `DECIMAL(18,2)` (signed — negatives are refunds/CMB credits) → float64;
   remaining declared columns are strings (nullable only where the field
   table allows empty values). Alternative: positional parsing pinned to
   the version's field table — rejected: brittle against Apple's
   documented habit of appending columns, and it cannot distinguish
   "column moved" from "row truncated". **Material assumption:** the header
   labels of the two requested report configurations match Apple's field
   tables; task 3.x pins this against fixture TSVs before parsing is
   finalized.
7. **Stream ↔ report configuration binding.** Two fixed streams:
   `sales` → (`SALES`, `SUMMARY`, `DAILY`, `1_0`) and `subscriptions` →
   (`SUBSCRIPTION`, `SUMMARY`, `DAILY`, `1_3`), each with its own declared
   field list and filter values resolved from the stream name (unknown
   stream → error listing declared names). Alternative: a
   constructor-configured report type — rejected: stream names double as
   dataset names, so row granularity and columns must be fixed per stream.
8. **Config: `AppStoreConnectSettings` (`pydantic-settings`) + constructor
   overrides.** `issuer_id` / `key_id` / `private_key_path` / `vendor_number`
   constructor arguments override `BALT_APP_STORE_CONNECT_ISSUER_ID`,
   `BALT_APP_STORE_CONNECT_KEY_ID`,
   `BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH`,
   `BALT_APP_STORE_CONNECT_VENDOR_NUMBER`; a missing value raises naming
   the variable; settings field descriptions name each variable so the
   class loads directly from the environment (facebook_ads precedent). The
   token is minted once per `extract()` (per-request `iat`/`exp`), sent as
   `Authorization: Bearer <jwt>` with `kid` in the header. The key file is
   read at extract time so key rotation is a file swap, and its contents
   never appear in errors.
9. **Deterministic order and batching.** Rows are sorted before batching by
   `report_date` first and then by every remaining declared column in
   declaration order, with a normalized sort key that orders NULL before
   any value (raw Python tuple comparison would raise on mixed
   `None`/`str`). The full-row key is a total order over the rows
   themselves, so interleaved per-day responses always yield byte-identical
   batches on rerun.
10. **Errors preserve context.** HTTP failures raise with status, endpoint,
    and a body snippet; when the body is Apple's JSON:API error document,
    the first `errors[].title`/`detail` is included (401 → bad/expired
    token, 403 → key role lacks Sales & Trends permission). A body that is
    neither gzip nor TSV raises describing the payload kind. Config errors
    name the environment variable. Because of Decision 5, none of these can
    coexist with emitted batches.
11. **Tests fake HTTP at one seam.** `tests/test_app_store_connect_connector.py`
    injects a fake transport through the constructor `transport=` seam
    (facebook_ads pattern) returning canned status/body pairs built from
    sanitized TSV fixtures, and pins a generated test ES256 key so token
    minting runs for real (headers/payload decoded and asserted). The five
    mandated cases run through `assert_connector_contract`; extras cover
    per-date request construction, 404-skip among populated dates, exact
    half-open boundary days, header-label projection and drift, config
    precedence and env-var naming, missing-extra wording, and batching at
    `_BATCH_ROWS = 2`. The contract gate registers a
    `_app_store_connect_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py` that injects a transport
    fixture for the canonical window.

## Risks / Trade-offs

- [Report days are Pacific-time days while the window contract is UTC] →
  the row's declared timestamp is the report day's UTC midnight and the
  filter is UTC-scoped; operators whose financial days are Pacific days
  align windows to them (documented in the README, facebook_ads
  precedent).
- [Daily granularity vs sub-day windows] → exact client-side filter with
  the honest semantics spelled out in Decision 4; partial boundary days
  are never split or NULL-filled.
- [Reports restate after publication (late refunds, corrections)] →
  re-extracting a closed window refreshes the partition under
  `overwrite_partition`; determinism covers identical sources, not
  vendor-side restatements.
- [A window's newest days may be unpublished at extract time] → 404 →
  zero rows for that date; the orchestrator's next scheduled rerun fills
  them in — this is the nightly report-fetch model, not a failure.
- [One HTTP request per window day per stream] → windows are
  orchestrator-bounded (daily loads = 1–2 requests); month-long backfills
  are ~30 sequential requests, well inside Apple's rate limits for this
  endpoint class.
- [`pyjwt[crypto]` pulls `cryptography` wheels] → confined to the optional
  extra per ADR 0003; core install stays pyarrow + pydantic-settings.
- [Token expiry mid-extract (exp ≤ 20 min)] → a token is minted per
  extract and covers only the day-requests of one window; expiry mid-run
  surfaces as a 401 that the orchestrator retries idempotently.
- [Header-label assumption] → pinned against fixture TSVs in tasks before
  the parsing task is considered done (Decision 6).

## Migration / Follow-ups

None: new files only; no existing behavior changes to deploy or roll back.
The integrator registers the contract-gate factory, adds the
`app-store-connect` extra to `pyproject.toml`, and archives the change so
`openspec/specs/connectors/app-store-connect/spec.md` lands.

## Open Questions

None — endpoint, report configurations, window mapping, auth, and ordering
are settled above.
