# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
`postgres`/`buildkite`/`slack` exemplars establish the house pattern for
fixed-schema HTTP SaaS sources: module-level `StreamSpec` constants in
`schemas.py`, spec-driven projection, constructor-over-environment config
through a pydantic-settings `BaseSettings` class, stdlib `urllib` behind an
injectable `transport=` seam, deterministic ordering, and contract tests
via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings only; no HTTP library and no vendor SDK may
enter the core.

Mailgun API facts verified against official sources:

- **Events**: `GET https://api.mailgun.net/v3/{domain_name}/events` with
  `begin` (always required; epoch seconds or formatted date), `end`,
  `ascending` (`yes`/`no`), `limit` (max 300), and filters (`event`,
  `recipient`, `tags`, …); "If you supply both an `end` range and an
  explicit direction, they must agree, otherwise the request errors", and
  `begin < end` means oldest→newest traversal
  (https://documentation.mailgun.com/docs/mailgun/user-manual/events/time-range;
  https://documentation.mailgun.com/docs/mailgun/user-manual/events/query-options;
  https://documentation.mailgun.com/docs/mailgun/api-reference/send/mailgun/events).
  Pages are followed via the returned `paging.next` URL. The endpoint is
  **deprecated in favor of the Logs API** and event data is retained "at
  least 3 days" (same reference).
- **Messages**: `GET /v3/{domain_name}/messages` returns
  `{"items": [...], "paging": {"first","last","next","previous"}}` where
  `next` is a fully-formed URL to request verbatim; items carry `id`,
  `event`, `timestamp` (epoch seconds with fractional part), `method`,
  `severity`, `log-level`, `recipient`, `message.headers.{to,from,subject,
  message-id}`, `storage.url`
  (https://documentation.mailgun.com/docs/mailgun/api-reference/send/mailgun;
  response example mirrored in the Mailgun OpenAPI spec
  https://raw.githubusercontent.com/mailgun/mailgun-mcp-server/main/src/openapi.yaml).
- **Auth**: the documented mechanism is HTTP Basic with username `api`
  (`curl --user 'api:YOUR_API_KEY' …`); the published OpenAPI defines
  `basicAuth` (https://documentation.mailgun.com/docs/mailgun/api-reference;
  https://mailgun.redocly.app/docs/mailgun/api-reference — OAS 3.1.0,
  "Servers: US Mailgun https://api.mailgun.net, EU Mailgun
  https://api.eu.mailgun.net").
- **Event polling caveat**: events are indexed asynchronously, so the
  newest pages can be incomplete and late events insert into pages you
  already fetched (https://documentation.mailgun.com/docs/mailgun/user-manual/events/event-polling).

Alternatives considered: **the newer Logs API (`POST /v1/analytics/logs`)**,
which supersedes Events — rejected for this change because the assignment
mandates the Events/Messages APIs and Logs is a POST/GraphQL-ish query
surface; recorded as a follow-up. **Suppressions streams
(`/v3/{domain}/bounces|complaints|unsubscribes`)** — rejected: no verified
time-range filter or window column on those listing endpoints, and
`events` already carries failure records (`failed`/`failed_for_permanent_
reason` events with `severity`). **An official SDK** (`mailgun-python`)
— rejected per ADR 0003: three stdlib GETs need no SDK, so no extra.

## Goals / Non-Goals

**Goals:**

- A `MailgunConnector` with `name = "mailgun"` exposing fixed `events` and
  `messages` streams with exact half-open `[start, end)` selection on the
  record timestamp, deterministic ascending order, and zero-batch
  schema-drift guarantees.
- Tests green with HTTP entirely faked at one transport seam.

**Non-Goals:**

- No sends, no domain/route/suppression management, no storage-content
  downloads (`storage.url` is carried as a column, never fetched).
- No Logs API, no suppression-list streams, no subaccount fan-out.
- No shared base class or helpers with any other connector — the protocol
  is structural (postgres/redshift precedent).

## Decisions

1. **Package layout follows the postgres house pattern**: new
   `src/balt/connectors/mailgun/` with `__init__.py` (connector +
   `StreamSpec` re-exports), `schemas.py` (fixed module-level schemas),
   `connector.py` (settings, transport, pagination, projection, ordering,
   errors), `README.md`, `CHANGELOG.md`. Fixed-schema camp: both streams
   are platform-defined delivery records.
2. **Endpoint set and window mapping — events.** Request is
   `GET {api_base}/v3/{domain}/events` with `begin=<floor(window.start)
   epoch s>`, `end=<ceil(window.end) epoch s>`, `ascending=yes`,
   `limit=300`. `begin < end` with an explicit agreeing direction is
   exactly the documented traversal; the parameters are padded to
   whole seconds so no in-window event is excluded server-side. The API's
   inclusive bounds cannot widen the window: every item's fractional
   `timestamp` is re-checked client-side against `[start, end)`.
3. **Window mapping — messages.** `GET {api_base}/v3/{domain}/messages`
   with the same second-padded `begin`/`end` plus a fixed page `limit`
   (assumption A1: the documented maximum page size), then client-side
   half-open filtering on `timestamp`.
4. **Pagination is `paging.next`, verbatim.** Both endpoints return
   `paging.next` as a fully-formed URL; the connector issues it as-is
   until it is absent (never re-encodes, never loops on a repeated URL).
5. **Two-phase extract: fetch, validate, then emit.** Phase 1 resolves
   settings, follows pages, decodes items, and keeps only in-window rows;
   phase 2 validates that every declared column is present across the
   window's rows (absent → `ValueError` naming stream and column with
   **zero batches**; present-but-`null` emits NULL — e.g. `severity` only
   exists on failures, `subject`/`from_address` are nested under
   `message.headers` and may be absent per record); phase 3 sorts by
   `(timestamp, id)` and slices `pa.RecordBatch.from_pylist` at
   `_BATCH_ROWS = 10_000`. Nothing is emitted before validation.
6. **Projection and types.** `events` → `id`, `event`, `timestamp`,
   `recipient`, `from_address` (`message.headers.from`), `subject`
   (`message.headers.subject`), `severity`, `tags` (compact JSON array),
   derived `event_date`. `messages` → `id`, `event`, `timestamp`,
   `recipient`, `from_address`, `subject`, `method`, `severity`,
   `storage_url`, derived `event_date`. Fractional epoch seconds parse to
   tz-aware UTC microseconds (`timestamp` fields are `tz="UTC"`);
   `event_date` is the UTC date of the timestamp, the `partition_by`
   column for `overwrite_partition`.
7. **Config and errors.** `MailgunSettings(BaseSettings)` exposes
   `api_key` ↔ `BALT_MAILGUN_API_KEY`, `domain` ↔ `BALT_MAILGUN_DOMAIN`,
   `api_base` ↔ `BALT_MAILGUN_API_BASE` (default
   `https://api.mailgun.net`; EU projects set
   `https://api.eu.mailgun.net`); constructor arguments override the
   environment; a missing value raises naming the variable. Auth is
   `Authorization: Basic base64("api:<key>")` on every request —
   Mailgun's documented mechanism — and the key never appears in URLs.
   Non-2xx responses raise `MailgunAPIError` carrying status, endpoint,
   and a body snippet (401 bad key, 404 unknown domain therefore surface
   with Mailgun's own message); `urllib.error.URLError` becomes a chained
   `ConnectionError("mailgun connection failed: …")` preserving the
   original. `pyproject.toml` is untouched: no extra, no new dependency.
8. **Ordering is `(timestamp, id)` ascending**, a total order derived from
   the source itself; page arrival order never leaks. Combined with
   window-bounded queries, an unchanged domain yields byte-identical
   batches on rerun (reconciliation on change happens downstream via
   `overwrite_partition` keyed on `event_date`).
9. **Independent duplicate, by house precedent.** No cross-imports with
   other connector packages; window semantics come from
   `src/balt/contracts.py` unchanged.
10. **Tests fake the transport at one seam.** `transport=` receives
    `(url, headers)` and returns the raw body; the fake records URLs and
    headers (asserting the Basic header present, key absent from URLs,
    `begin`/`end` derived from the window). The five mandated cases run
    through `assert_connector_contract`; extras cover `paging.next`
    traversal (both endpoints), boundary keep/drop at `[start, end)`,
    second-padded bounds, deterministic ordering under shuffled pages,
    nested-header projection, declared-missing-field zero-batch drift,
    extra-field drop, config precedence and variable naming, and batching
    at `_BATCH_ROWS = 2`. A contract-case module joins
    `tests/contract_cases/mailgun.py` in `tests/test_connector_contract_gate.py`.

## Assumptions

- **A1**: the Messages API caps `limit` per page (documented default 25);
  the implementation requests a conservative fixed page size and relies
  solely on `paging.next`, so even if the cap differs the cursor loop is
  unaffected.
- **A2**: both endpoints accept second-granularity `begin`/`end` and treat
  them inclusively; the client-side half-open filter makes inclusivity
  unobservable, and padding with `floor(start)`/`ceil(end)` guarantees
  coverage.
- **A3**: response shapes as documented: `items[]` with the fields in
  Decision 6, `paging.next` string-or-absent. A shape change surfaces as
  the declared-missing-field zero-batch error, not silent null-fill.
- **A4**: the `events`/`messages` deprecation notices do not remove these
  endpoints in the planning horizon; the Logs-API migration is a
  follow-up change if that happens.
- **A5**: no official Python SDK is required; stdlib HTTP satisfies ADR
  0003 without an optional extra.

## Risks / Trade-offs

- **Events API deprecation**: Mailgun marks Events deprecated in favor of
  the Logs API — accepted because the assignment mandates Events/Messages;
  the surface is two GETs, so a later Logs-backed connector is a small
  follow-up (A4).
- **Short retention**: events are kept "at least 3 days", so windows older
  than retention legitimately extract zero rows (valid empty stream; the
  README documents the retention expectation).
- **Late-arriving events near "now"**: Mailgun's own polling guidance says
  recent pages can be incomplete — mitigated by the house pattern of
  windowing recent data on rerun: `overwrite_partition` makes a re-extract
  of the window authoritative. Historical windows (the normal backfill)
  are unaffected.
- **Full scan of messages within the window** is inherent to a time-filtered
  log API; `limit`-sized pages bound memory, and the row buffer is bounded
  by window size (orchestrator slices daily).
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory and archives the change. Follow-ups: a Logs-API
events stream if Events is sunset, and suppression streams if a verified
window column appears.
