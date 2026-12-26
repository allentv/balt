# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The archived
`salesforce` connector is the house template for sObject-style REST
sources: a caller-supplied stream-name → object binding map, one fixed
generic record schema in `schemas.py`, a constructor-over-environment
`pydantic-settings` `BaseSettings` class, second-precision window literals
with an exact client-side re-check, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings, so HTTP comes from the standard library behind an
injectable `transport=` seam.

Endpoint facts verified against Salesforce's Account Engagement API docs
(2026-12-26):

- Queries are `GET https://pi.pardot.com/api/v5/objects/<object-collection>?<params>`;
  `fields` is **required** (comma-delimited allow-list), `limit` is
  1–1000 (default 200), `orderBy` accepts a **single** field plus optional
  `ASC`/`DESC` (default `id ASC`), `offset` is deprecated and capped at
  2000 — https://developer.salesforce.com/docs/marketing/pardot/guide/version5overview.html
- Date filters are per-field operators — `createdAtAfter` (non-inclusive),
  `createdAtAfterOrEqualTo`, `createdAtBefore` (non-inclusive),
  `createdAtBeforeOrEqualTo` and the same four on `updatedAt` — combined
  with AND; `DateTime` values are ISO 8601 **with a UTC offset**
  (`YYYY-MM-DDTHH:MM:SS+/-HH:MM`) and a literal `+` must be URL-encoded —
  https://developer.salesforce.com/docs/marketing/pardot/guide/prospect-v5.html
- Responses are `{"values": [...], "nextPageToken": ..., "nextPageUrl": ...}`;
  a follow-up request carrying `nextPageToken` may send **only** `fields`
  alongside it (any other parameter → `400`), tokens expire after **4
  hours**, a token sequence is capped at **100,000 records** (beyond that
  no token is returned and the docs direct callers to the asynchronous
  Export API), and no token is issued when the result set is smaller than
  `limit` — same overview URL; opportunities are the same shape:
  https://developer.salesforce.com/docs/marketing/pardot/guide/opportunity-v5.html
- Auth is `Authorization: Bearer <access_token>` plus the
  `Pardot-Business-Unit-Id` header; the token comes from a Salesforce
  OAuth flow with the `pardot_api` scope (refresh-token or authorization-
  code grant) — https://developer.salesforce.com/docs/marketing/pardot/guide/getting-started.html;
  failures such as `access_token is invalid, unknown, or malformed` are
  documented per code:
  https://developer.salesforce.com/docs/marketing/pardot/guide/error-codes.html
- v5 data "isn't always real time" (same overview URL), and querying
  prospects with AMPSEA can return duplicate emails — records are keyed by
  `id` regardless.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream per caller-bound object collection (launch set:
  `prospects`, `opportunities`), exact half-open `[start, end)` record
  selection on `updatedAt`/`createdAt`, deterministic ascending order, and
  complete token pagination.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- OAuth token acquisition or refresh (password grant, refresh grant,
  authorization-code flow) — the connector consumes a token minted
  outside; only the token and business unit id are used.
- The asynchronous Export API (needed only past the 100k sequence cap),
  object creation/write endpoints, `deleted` record extraction, v4
  endpoints and their `doQuery` dialect, and automatic retry on rate
  limiting — all outside this change.
- Field lists beyond the fixed generic schema (email, score, stage, …) —
  each future field is a deliberate schema change, not introspection.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"values": [...], "nextPageToken": ...}` payloads).
   Alternatives: `requests`/`httpx` — rejected (the core dependency rule
   allows no HTTP libraries); a Salesforce/Pardot SDK — rejected (none
   needed, so ADR 0003's optional-extra mechanism stays unused);
   monkeypatching urllib — rejected (brittle).
2. **Salesforce-style binding map over one fixed generic schema.** The
   constructor takes `objects={"<stream-name>": "<v5 object collection>"}`
   (e.g. `{"prospects": "prospects", "opportunities": "opportunities"}`);
   every v5 collection exposes `id`, `createdAt`, and `updatedAt`, so
   `schemas.py` declares a single `PARDOT_RECORD_SCHEMA` (`id` int64,
   `created_at`/`updated_at` tz="UTC" timestamps, derived `event_date`
   date32) and a `records_stream_spec(name)` factory — one `StreamSpec`
   per bound stream with `partition_by=("event_date",)` and the default
   `overwrite_partition` write mode. Alternatives: a fixed single stream
   (hubspot style) — rejected: the sObject/query framing the assignment
   targets is inherently per-collection, and the map costs one validation
   loop; fully caller-declared schemas (neo4j style) — rejected: the
   generic schema is the connector's contract (spec-driven projection),
   not a per-caller choice.
3. **Window binding via the per-field filter operators, second-precision
   literals.** The query carries
   `<date_field>AfterOrEqualTo=<floor(start)>` and
   `<date_field>Before=<ceil(end)>` formatted as
   `YYYY-MM-DDTHH:MM:SS+00:00` with the `+` URL-encoded (`%2B00:00`) —
   `After`/`Before` are documented non-inclusive, so `AfterOrEqualTo` at
   the floored start and `Before` at the ceiled end can only over-select.
   Each record's parsed offset timestamp is converted to UTC and re-checked
   against exact `[start, end)` during batch construction (salesforce
   Decision 3), keeping the BALT contract independent of literal
   precision. `date_field` is a constructor argument restricted to the
   allowlist `updatedAt` (default — the incremental key) and `createdAt`.
4. **Page-token pagination with the token-only follow-up rule.** The first
   request carries `fields`, the window filter, `orderBy=<date_field> ASC`,
   and `limit=1000`; each `nextPageToken` follow-up carries **only**
   `fields` and the token (the API rejects anything else — filters and
   sort are encapsulated in the token). Pagination ends when no token
   returns; a page with exactly `limit` rows and no token means the
   100,000-record sequence cap was hit, so the connector raises an
   actionable error naming the cap and the Export API rather than
   emitting a truncated window (salesforce `REQUEST_LIMIT_EXCEEDED`
   precedent). Alternatives: deprecated `offset` paging — rejected (capped
   at 2000 and suppresses tokens); keyset re-query on the date field after
   a cap — rejected (adds boundary-dedupe and single-field-tie complexity
   for a rare case the error surfaces clearly).
5. **Buffer, exact-filter, sort, batch.** Rows from all pages are
   collected, re-checked against `[start, end)` (keep `== start`, drop
   `== end`), sorted by `(date field, id)` ascending — `orderBy` accepts a
   single field, so the `id` tie-break happens client-side — and emitted
   as `pa.RecordBatch` slices of `_BATCH_ROWS = 10_000` (postgres).
   Buffering the window (bounded by orchestrator window slicing) buys the
   deterministic total order and the zero-batch guarantees; page order
   alone is not deterministic under date ties.
6. **Spec-driven projection and identifier validation.** `fields` is
   built from the declared columns (`id`, `createdAt`, `updatedAt`); a 200
   payload missing a declared field raises naming stream and field before
   any batch; undeclared response fields are dropped, never read.
   `event_date` is derived from the configured date field so partitioning
   matches the window key. The object collection name is interpolated into
   the path, so it MUST match `^[A-Za-z][A-Za-z0-9_]*$` and the date field
   MUST be on the allowlist before any request (salesforce Decision 4);
   violations raise naming the value.
7. **Auth and config.** Constructor `access_token`/`business_unit_id`
   override `BALT_PARDOT_ACCESS_TOKEN`/`BALT_PARDOT_BUSINESS_UNIT_ID`;
   environment loading goes through a `pydantic-settings` `BaseSettings`
   subclass (`PardotSettings`) whose field descriptions name each
   variable; missing value raises naming the variable. Requests send
   `Authorization: Bearer <token>` and `Pardot-Business-Unit-Id: <id>`
   against the fixed `https://pi.pardot.com` base (the business unit, not
   a host, selects the instance data). Alternative: running a Salesforce
   OAuth grant inside the connector — rejected: secrets, refresh, and
   connected-app policy are orchestration concerns (salesforce Decision 7).
8. **Package layout.** `src/balt/connectors/pardot/` keeps `__init__.py`
   import-only (re-exports `PardotConnector` and the `StreamSpec`
   factory); `schemas.py` holds the fixed record schema,
   `connector.py` holds transport, settings, query construction,
   identifier validation, token pagination, boundary filtering, ordering,
   and error handling, `README.md` documents the endpoint, auth, the
   external-OAuth note, environment variables, stream-to-collection
   binding, and a usage example, and `CHANGELOG.md` tracks revisions.
9. **Tests fake the transport at one seam.** `tests/test_pardot_connector.py`
   injects a fake transport recording every URL and header. The five
   mandated cases run through `assert_connector_contract`; extras cover
   request construction (encoded window literals, single-field `orderBy`,
   `limit=1000`), the token-only follow-up (asserting no filter/limit/
   sort accompanies a token), the sequence-cap error, boundary records,
   identifier/allowlist validation before any request, config precedence
   and env-var naming, drift (extra response field unchanged; declared
   field missing raises with zero batches), `(date field, id)` ordering
   under tied timestamps, and batching at `_BATCH_ROWS = 2`. The contract
   gate registers a `_pardot_contract_case` factory in `_FACTORIES` of
   `tests/test_connector_contract_gate.py`, injecting the same fake.

## Risks / Trade-offs

- [Page token expires after 4 hours mid-extract] → surfaces as an
  actionable API error naming the token; windows are orchestrator-sliced,
  so only pathological extracts approach 4 hours.
- [100,000-record sequence cap on dense windows] → raised as an actionable
  error (never silent truncation); the documented remedy — narrower
  window, `createdAt`/`updatedAt` partitioning, or the Export API — is in
  the README. No auto-bisection: a daily window on a normal instance sits
  far below the cap.
- [v5 data lag ("isn't always real time")] → windows are expected to be
  historical/UTC-day aligned so lag has passed before extraction; noted in
  the README.
- [Single-field `orderBy` lets equal timestamps interleave differently
  page-to-page] → client-side `(date field, id)` sort restores a total
  order derived from the source itself; idempotent reruns stay identical.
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
Archive after implementation so `openspec/specs/connectors/pardot/`
receives the delta.

## Open Questions

None — endpoint, window binding, token pagination rules, and config shape
are settled above.
