# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `facebook_ads`
exemplar establishes the HTTP SaaS pattern this change follows: fixed
module-level `StreamSpec`s in `schemas.py`, an injectable stdlib-HTTP
transport seam, constructor-over-environment config through a
`pydantic-settings` `BaseSettings` class, exact client-side half-open
filtering over over-fetched server bounds, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings, so HTTP comes from the standard library.

Endpoint facts verified against Twilio's official docs and Twilio's official
OpenAPI spec (github.com/twilio/twilio-oai, `spec/json/twilio_api_v2010.json`)
on 2026-12-26:

- Base URL `https://api.twilio.com/2010-04-01`; authentication is HTTP
  Basic with the Account SID as username and the Auth Token as password
  (`Authorization: Basic base64(AccountSid:AuthToken)`); the account sid
  also appears in every path.
- `GET /Accounts/{AccountSid}/Usage/Records/Daily.json` (subresource of the
  Usage Records list, alongside `AllTime`/`Monthly`/`Yearly`/`Today`/...)
  returns one record per usage category per day. Query parameters on the
  list resource: `StartDate` ("Only include usage that has occurred on or
  after this date. Specify the date in GMT and format is `YYYY-MM-DD`"),
  `EndDate` ("on or before"), `Category`, `IncludeSubaccounts` (docs:
  default `true` includes subaccount usage), `PageSize` (default 50, max
  1000), `Page`, `PageToken`. Record properties: `category`, `description`,
  `start_date`, `end_date` (`YYYY-MM-DD` GMT), `count`, `price`,
  `price_unit`, plus `account_sid`/`api_version`/`as_of`/`uri`.
- `GET /Accounts/{AccountSid}/Messages.json` query parameters, per Twilio's
  OpenAPI spec: `To`, `From`, `DateSent`, `DateSent<`, `DateSent>`
  (each accepting `YYYY-MM-DD`, `>=YYYY-MM-DD`, `<=YYYY-MM-DD`), `PageSize`
  (default 50, max 1000), `Page`, `PageToken`. **There is no `DateCreated`
  filter on this resource** — verified directly against the spec's parameter
  list for that path; `date_created` exists only as a response field (RFC
  2822 GMT, alongside `date_sent`). Message list results are ordered by
  `date_sent`, most recent first.
- List responses share one envelope: the resource array (`usage_records` /
  `messages`) plus `next_page_uri` — an absolute **path** (e.g.
  `/2010-04-01/Accounts/AC.../Messages.json?...`) that already re-encodes
  the filters and page cursor; it is `null` on the last page.
- Errors return JSON such as `{"status": 401, "message": "...", "code":
  20003, "more_info": "..."}`.

**Recorded discrepancy with the change brief:** the brief says "messages
with date-created filters". Twilio's Messages list exposes no
`DateCreated` filter (verified in the official OpenAPI spec, above), so the
window binds to `date_sent` server-side (`DateSent>=`/`DateSent<=` day
bounds) and exactly client-side on the parsed `date_sent`; `date_created` is
carried as a declared column but does not drive window selection. Binding
the window to `date_created` instead was rejected: list order is
`date_sent` descending, so an unbounded-above prefilter (needed because
`sent >= created` gives no upper bound derivable from `DateSent`) would
page through all messages after the window before reaching it.

Material assumptions recorded explicitly:

- The daily subresource's rows satisfy `start_date == end_date == one GMT
  day` (the docs describe `Daily` as "one UsageRecord per category per
  day"); the connector windows on `start_date`.
- The `DateSent<=`/`DateSent>=` day bounds exclude messages whose
  `date_sent` is null, and such messages are never emitted anyway (they
  cannot be placed inside any window).
- `price` arrives as a decimal string (Twilio returns strings for monetary
  values) and is converted to the declared float64.

Alternatives considered: `twilio-python` as a dependency (rejected — vendor
SDK outside the dependency budget; two GET endpoints and a Basic header do
not warrant an extra per ADR 0003); the ungrouped `/Usage/Records.json`
range view (rejected — its records summarize whole multi-day periods, so
rows would not align with day-partitioned loads; `Daily` gives per-day
rows); `Messages` filtered on `DateCreated` (rejected — unsupported, see
discrepancy above); `requests`/httpx (rejected — core dependency rule).

## Goals / Non-Goals

**Goals:**

- A `TwilioConnector` with `name = "twilio"` and two fixed-schema streams
  (`usage_records`, `messages`) with exact half-open window semantics,
  deterministic order, and zero-batch guarantees on every failure path.
- Day-granularity window mapping for usage records documented and tested
  like facebook-ads; day-bounded server prefilter + exact client-side filter
  for messages.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Any write/cancel/redact operation, subaccount enumeration, or fetch of
  individual resources by sid.
- Filtering by `To`/`From`/`Category` beyond what the window needs (a
  future `Category` scoping knob could become a constructor argument).
- OAuth, token rotation, or API-key auth (Basic auth with the account
  credentials is the documented scheme).
- Retry/backoff on 429 (the orchestrator retries; loads are idempotent via
  `overwrite_partition`). A shared base class with other connectors — the
  protocol is structural.

## Decisions

1. **Package layout and schema style.** `src/balt/connectors/twilio/` with
   import-only `__init__.py` re-exporting `TwilioConnector` and the two
   declared `StreamSpec` constants, `schemas.py` with the fixed
   module-level schemas, `connector.py`, `README.md`, `CHANGELOG.md`. Fixed
   schemas (postgres/facebook camp), not caller-declared bindings: both
   resources have stable vendor-documented shapes.
2. **Transport: stdlib `urllib.request` + `json` with an injectable
   `transport=` constructor seam** (`Transport = Callable[[str,
   Mapping[str, str]], tuple[int, bytes]]`, the facebook_ads shape). Every
   request carries `Authorization: Basic base64(account_sid:auth_token)` —
   the header is built at request time and never logged.
3. **Usage-records window mapping (day granularity, facebook-ads style).**
   `extract()` computes `since = window.start` GMT date and
   `until = window.end` GMT date and sends them as inclusive
   `StartDate`/`EndDate` (over-fetching at most the boundary days), then
   re-checks every row client-side: `start_date` becomes UTC midnight and
   the row is emitted iff that midnight ∈ `[start, end)`. Same honest
   sub-day consequences as facebook-ads: a window starting after midnight
   excludes that day's record, a window ending after midnight includes the
   day whose midnight is inside it, a fully sub-day window yields zero rows.
   `IncludeSubaccounts=false` is sent explicitly so the stream is scoped to
   the configured account regardless of the documented default (`true`) —
   one less source of drift between accounts and reruns.
4. **Messages window mapping.** Server-side prefilter
   `DateSent>=<start GMT date>` and `DateSent<=<end GMT date>` (day bounds
   derived only from the window; inclusive bounds over-fetch at most the
   boundary day), then the exact client-side filter: parse `date_sent`
   (RFC 2822 GMT) to a tz-aware UTC instant and emit iff
   `start <= date_sent < end`. Messages with null `date_sent` are never
   emitted (they cannot be placed in any window). `date_created` is parsed
   and declared but never drives selection (see the recorded discrepancy).
5. **Pagination.** Both streams request `PageSize=1000` (the documented
   maximum) and follow `next_page_uri` — resolved as
   `https://api.twilio.com<path>`, with the original query string dropped,
   because the URI already re-encodes filters and the page cursor — until it
   is null. All pages are collected, filtered, and sorted before any batch
   exists, so a failure on any page aborts with zero batches.
6. **Deterministic order.** Usage records sorted ascending by
   (`start_date`, `category`); messages sorted ascending by
   (`date_sent`, `sid`) — the API's default newest-first order is not
   stable for reruns — then flushed in 10,000-row batches (`_BATCH_ROWS`).
7. **Spec-driven projection.** Parsing reads only declared keys; undeclared
   fields (e.g. `media_url`, `uri`, `subaccount`, `more_info`) are dropped,
   never widen the schema. `usage_records` columns: `category`,
   `description` (nullable), `start_date`, `end_date` (UTC midnight of the
   GMT dates), `count` (int64), `price` (float64 from the decimal string),
   `price_unit` — `category`/`start_date`/`end_date` are mandatory (missing
   → raise naming stream and field before any batch). `messages` columns:
   `sid`, `date_created`, `date_sent` (nullable), `from`, `to`,
   `direction`, `status` (mandatory set), `body` (nullable), `price`
   (nullable float64), `num_segments` (nullable int64), `error_code`
   (nullable int64), `error_message` (nullable) — absent optional keys →
   NULL; a missing mandatory key raises.
8. **Schema and load shape.** Both streams derive `event_date` (`date32`)
   from their window timestamp (`start_date` / `date_sent`), use
   `partition_by=("event_date",)`, and the default
   `write_mode="overwrite_partition"`; every timestamp field is
   `timestamp[us, tz="UTC"]`.
9. **Config resolution.** `TwilioSettings(BaseSettings)` with
   `env_prefix="BALT_TWILIO_"` (`account_sid`, `auth_token`, field
   descriptions naming each variable); constructor arguments override the
   environment; a missing value raises naming the `BALT_...` variable; the
   token is never logged. Unknown stream names raise listing the declared
   streams.
10. **Errors preserve context.** Twilio error payloads raise with `code`,
    `message`, and status (e.g. 20003 authentication failure); HTTP-level
    failures raise with status, endpoint, and a body snippet; a body without
    the expected structure raises describing the parse failure. No partial
    batch is emitted from a failed page.
11. **Tests fake the transport at one seam.**
    `tests/test_twilio_connector.py` injects a fake transport and covers
    the five mandated cases through `assert_connector_contract`, plus:
    usage-record day boundaries kept/dropped (inclusive `EndDate` never
    leaks), `DateSent` bound encoding (`DateSent%3E=`/`DateSent%3C=`),
    `next_page_uri` following with query strings dropped and `null`
    termination, `IncludeSubaccounts=false`, null-`date_sent` messages
    excluded, Basic-auth header contents, config precedence and env-var
    naming, drift (extra response fields leave the stream unchanged;
    missing `sid` raises with zero batches), string-price conversion, and
    batching at `_BATCH_ROWS = 2`. The contract gate registers a
    `_twilio_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`.

## Risks / Trade-offs

- **Brief-vs-API discrepancy on message date filtering** → recorded above:
  the window binds `date_sent` (the only filterable date), `date_created`
  stays a declared column; documented in the README so operators do not
  expect created-at windowing.
- **Day-granular server prefilter vs sub-day windows** → exactness is
  preserved by the client-side filter; a sub-day window simply selects among
  the over-fetched boundary-day messages.
- **Null-`date_sent` messages (queued/failed/canceled) never appear** →
  they cannot be assigned to a window; documented rather than guessed.
- **Full-window materialization in memory** → required for the zero-batch
  abort guarantee and the deterministic sort (facebook-ads/valkey precedent);
  bounded by the orchestrator's window slicing.
- **RFC 2822 timestamps** → parsed with the stdlib `email.utils`
  parser and normalized to tz-aware UTC; an unparsable timestamp on a
  mandatory field raises naming the stream.
- **Usage finalized after invoicing (late price corrections)** →
  re-extracting a closed window refreshes the partition under
  `overwrite_partition`; determinism covers identical sources, not vendor
  restatements.
- **No live integration test** → same seam as every other connector: the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
`_twilio_contract_case` factory, and the change archives with no SPEC.md or
pyproject.toml version edit.
