# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` constants in
`schemas.py`, spec-driven projection, constructor-over-environment config
via a `pydantic-settings` `BaseSettings` class, deterministic ordering, and
contract tests via `balt.testing.assert_connector_contract`. Core
dependencies are pyarrow and pydantic-settings, so HTTP comes from the
standard library behind an injectable `transport=` seam.

Endpoint facts verified against Zendesk's docs (2026-12-26):

- The cursor-based incremental export endpoints are
  `GET /api/v2/incremental/tickets/cursor.json?start_time={unix_time}` and
  `GET /api/v2/incremental/users/cursor.json` (also custom object
  records); `start_time` is used only on the initial request, every later
  page is fetched with `cursor={after_cursor}`, each page carries
  `after_cursor`/`after_url` and the `end_of_stream` boolean, and Zendesk
  "highly encourages" cursor mode over time-based mode for its consistent
  page sizes — https://developer.zendesk.com/api-reference/ticketing/ticket-management/incremental_exports/
- The initial `start_time` must be more than one minute in the past, and
  ticket/ticket-event exports never return data for **the most recent
  minute** (race-condition window); time-based pages may repeat items,
  `count` must not be used to detect the last page, and `end_time` equals
  the `generated_timestamp` of the last item on the page (exports are
  returned in update-time order) —
  https://developer.zendesk.com/documentation/api-basics/working-with-data/using-the-incremental-export-api/
- Regular list endpoints paginate with offset or `page[size]` cursor
  pagination and carry no server-side time filter —
  https://developer.zendesk.com/api-reference/introduction/pagination/
- API-token authentication is HTTP Basic with the API user's email and
  token in the `"<email>/token:<token>"` form —
  https://developer.zendesk.com/documentation/api-basics/authentication/
- Ticket fields include `id`, `created_at`, `updated_at`, `status`,
  `priority`, `subject`, `assignee_id`, `requester_id` (several nullable)
  — https://developer.zendesk.com/api-reference/ticketing/tickets/tickets/;
  user fields include `id`, `created_at`, `updated_at`, `name`, `email`,
  `role`, `active` — https://developer.zendesk.com/api-reference/users/users/

## Goals / Non-Goals

**Goals:**

- Two fixed-schema streams (`tickets`, `users`) with exact half-open
  `[start, end)` selection on `updated_at`, deterministic ascending
  order, full cursor pagination with an early stop at the window end, and
  idempotent reruns.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- The time-based (`next_page`/`end_time`) export mode, standard list
  endpoints, the Search API, side conversations, attachments, ticket
  events/audits, organizations, and incremental user **schemas** — each
  future stream is its own schema change.
- OAuth token provisioning (API tokens are minted in the Zendesk admin
  UI), automatic retry on rate limits, and webhook/push exports — all
  outside the connector.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"tickets": [...], "after_cursor": ..., "end_of_stream": ...}` page
   payloads). Alternatives: `requests`/`httpx` — rejected (the core
   dependency rule allows no HTTP libraries); a Zendesk SDK — rejected
   (none needed, so ADR 0003's optional-extra mechanism stays unused);
   monkeypatching urllib — rejected (brittle).
2. **Two fixed module-level `StreamSpec`s in `schemas.py` (the fixed
   schema-as-code camp — the shape the other fixed-stream connectors
   chose).** Zendesk's ticket and user objects have documented,
   stable shapes, so `tickets` and `users` are declared as code with
   tz="UTC" timestamps, nullable optional fields (`priority`, `subject`,
   `assignee_id`, `requester_id`, `email`, `active`), non-empty primary
   key `id`, derived `event_date` (UTC date of `updated_at`),
   `partition_by=("event_date",)`, and the default `overwrite_partition`
   write mode. Alternatives: caller-declared bindings (neo4j/kafka camp)
   — rejected: producers don't vary these schemas per instance; a single
   stream — rejected: tickets without their users is an incomplete
   support dataset.
3. **Window binding through the incremental cursor export.** The initial
   request is `GET {base_url}/api/v2/incremental/{stream}/cursor.json?start_time=<floor(window.start) in epoch seconds>`,
   derived only from `ExtractWindow` (never wall clock). Every record's
   parsed `updated_at` is re-checked against exact `[start, end)` during
   batch construction (the export itself has no end parameter), and
   pagination stops at the first record whose `updated_at >= window.end`
   — exports arrive in update-time order (the guide defines `end_time` as
   the last item's `generated_timestamp`), so nothing relevant follows
   it. The stream's date field is necessarily `updated_at`: incremental
   exports key on update time, so there is no `created_at` alternative to
   allowlist. Alternative: pass a synthetic `start_time` and trust the
   server — rejected: the export cannot bound the end of the window.
4. **Cursor pagination with early termination.** The first page carries
   `start_time`; every later page carries only the `cursor` parameter
   re-fetched from `after_cursor` (never a fresh `start_time`, which would
   restart the stream). Pagination ends at `end_of_stream: true` or the
   window-end early stop from Decision 3, whichever comes first.
   Alternatives: time-based mode (`next_page`/`end_time`) — rejected:
   Zendesk documents duplicate items across overlapping windows and an
   unreliable `count` in that mode; regular list endpoints with
   `page[size]` cursor pagination — rejected: they have no server-side
   time filter, so an old window would scan the entire history.
5. **Dedupe by `id`, then order client-side.** Incremental exports can
   repeat a record across page boundaries when items share a timestamp, so
   rows are deduplicated by `id` (first occurrence wins), sorted by
   `(updated_at, id)` ascending — the tie-break supplies the total order
   the export's single timestamp key cannot — and emitted as
   `pa.RecordBatch` slices of `_BATCH_ROWS = 10_000` (postgres). The
   whole window is buffered (orchestrator-sliced, Arrow-side) to buy the
   deterministic order and the zero-batch guarantees.
6. **Spec-driven projection.** Incremental exports return whole objects
   (no field selection), so the declared schema does the cutting: a
   record carries only the declared keys; undeclared fields (urls,
   `custom_fields`, `tags`, `via`, `organization_id`, …) are dropped,
   never read; a declared field absent from every record of a successful
   response raises naming stream and field before any batch. Field
   present with JSON `null` is a NULL value, not drift.
7. **Auth and config.** Constructor `base_url`/`email`/`api_token`
   override `BALT_ZENDESK_BASE_URL` (e.g.
   `https://<subdomain>.zendesk.com` — covering every regional host),
   `BALT_ZENDESK_EMAIL`, and `BALT_ZENDESK_API_TOKEN`; environment
   loading goes through a `pydantic-settings` `BaseSettings` subclass
   (`ZendeskSettings`) whose field descriptions name each variable;
   missing value raises naming the variable. Requests send HTTP Basic
   `base64("<email>/token:<api_token>")`. Alternatives: OAuth bearer
   tokens — rejected for now (one documented auth scheme keeps the
   connector and README unambiguous; API tokens are the standard ETL
   path); deriving the host from a subdomain parameter — rejected
   (regional hosts don't fit the `<subdomain>.zendesk.com` pattern
   everywhere).
8. **Package layout.** `src/balt/connectors/zendesk/` keeps
   `__init__.py` import-only (re-exports `ZendeskConnector` and the
   `StreamSpec`s); `schemas.py` holds the two fixed stream specs,
   `connector.py` holds transport, settings, cursor pagination, boundary
   filtering, dedupe/order, and error handling, `README.md` documents the
   endpoint, auth, environment variables, streams, the export's
   one-minute exclusion window, and a usage example, and `CHANGELOG.md`
   tracks revisions. The contract gate discovers `ZendeskConnector`
   structurally.
9. **Tests fake the transport at one seam.** `tests/test_zendesk_connector.py`
   injects a fake transport recording every URL, query string, and auth
   header. The five mandated cases run through
   `assert_connector_contract`; extras cover the request shape (initial
   `start_time` epoch derived from the window, cursor-only follow-ups),
   `end_of_stream` termination, the window-end early stop (no page
   requested after a record at `>= end`), boundary records, dedupe across
   pages, config precedence and env-var naming, drift (extra response
   field unchanged; declared field missing raises with zero batches),
   `(updated_at, id)` ordering under tied timestamps, and batching at
   `_BATCH_ROWS = 2`. The contract gate registers a
   `_zendesk_contract_case` factory in `_FACTORIES` of
   `tests/test_connector_contract_gate.py`, injecting the same fake.

## Risks / Trade-offs

- [The export excludes the most recent minute, and `start_time` must be
  >1 minute in the past] → windows are expected to be historical/
  UTC-day aligned by the orchestrator, so both constraints hold
  automatically; the README states it explicitly. No wall-clock guard is
  added (the connector never reads current time).
- [Window-end early stop assumes update-time ordering across pages]
  → ordering is documented (`end_time` is the last item's timestamp);
  even if violated, the client-side `[start, end)` filter drops
  out-of-window records — only a hypothetical out-of-order record after
  the stop point could be missed, and a rerun of the (unchanged) window
  would fetch it.
- [Rate limiting has no automatic retry] → an actionable error instead of
  hidden backoff; retry policy belongs to the orchestrator (consistent
  with the other HTTP connectors).
- [Records updated mid-extract can move into or out of the window] →
  dedupe plus a single extract pass bound the impact; the rerun/idempotency
  contract is unaffected, and `overwrite_partition` reconciles
  overlapping windows downstream.
- [Buffered window in memory] → same trade-off as kafka/hubspot/marketo;
  bounded by the orchestrator's window slicing.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to
  UTC days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.
Archive after implementation so `openspec/specs/connectors/zendesk/`
receives the delta.

## Open Questions

None — endpoints, cursor shape, window-end termination, and config shape
are settled above.
