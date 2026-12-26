# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: module-level fixed `StreamSpec`
constants in `schemas.py`, spec-driven projection, constructor-over-
environment config via `pydantic-settings`, deterministic ordering, and
contract tests via `balt.testing.assert_connector_contract`. HTTP comes
from the standard library with an injectable transport seam (the archived
`facebook_ads` change is the precedent). Core dependencies stay pyarrow and
pydantic-settings; RevenueCat needs no extra.

API facts verified against RevenueCat's published OpenAPI document and
docs (2026-12-26):

- Base `https://api.revenuecat.com/v2`, `Authorization: Bearer <secret key>`
  (`sk_`-prefixed, created in the dashboard; revenuecat.com/docs/projects/authentication).
  Every response declares its rate-limit domain; the Customer Information
  domain is **480 requests/minute**, and a 429 carries `Retry-After` plus a
  machine-readable body (`retryable`, `backoff_ms`) — see the rate-limit
  section of revenuecat.com/docs/api-v2.
- `GET /projects/{project_id}/customers` (permission
  `customer_information:customers:read`) accepts only `starting_after`,
  `limit` (default 20, **clamped** to 1–100), and `search`; responses are
  `{object: "list", items: [...], next_page: <path+query or null>}` with
  `next_page` giving the ready-made cursor URL. Customer items carry `id`,
  `first_seen_at`, `last_seen_at` (epoch **milliseconds**),
  `last_seen_app_version`, `last_seen_country`, `last_seen_platform`,
  `last_seen_platform_version`, plus nested `active_entitlements`/
  `attributes`/`experiment` objects (revenuecat.com/docs/api-v2/customer).
- `GET /projects/{project_id}/customers/{customer_id}/purchases`
  (permission `customer_information:purchases:read`) accepts
  `environment`, `starting_after`, `limit`, `expand`; purchase objects
  carry `id`, `customer_id`, `original_customer_id`, `product_id`,
  `purchased_at` (epoch ms), `revenue_in_usd {currency, gross, commission,
  tax, proceeds}`, `quantity`, `status` (`owned`|`refunded`),
  `environment`, `store`, `store_purchase_identifier`, `ownership`,
  `country` (nullable) (revenuecat.com/docs/api-v2/customer/resources).
- There is **no server-side time filter anywhere on the list path**:
  verified against the published spec
  (`revenuecat.com/docs/redocusaurus/openapi-v2.yaml`, "Developer API"
  2.0.0) — no `created_after`/`updated_since` on customers, subscriptions,
  purchases, or events; the only endpoints with date parameters are
  `audit_logs` (project-configuration changes, not customer data) and the
  dashboard-configured Scheduled Data Exports push. There is likewise **no
  project-wide transactions or purchases list**: `/projects/{id}/subscriptions`
  and `/projects/{id}/purchases` are search endpoints requiring a store
  identifier, so transactions are reachable only per customer.
- The cursor is the record's own (possibly percent-encoded) id inside
  `next_page`; re-encoding the extracted cursor double-encodes ids like
  `$RCAnonymousID:...` and causes infinite pagination loops — this exact
  bug shipped in Airbyte's connector (github.com/airbytehq/airbyte/issues/70315).

## Goals / Non-Goals

**Goals:**

- A `RevenueCatConnector` with `name = "revenuecat"` exposing two
  fixed-schema streams with exact half-open window semantics derived only
  from `ExtractWindow`, deterministic order, and zero-batch failure
  guarantees.
- Correct cursor pagination (follow `next_page` verbatim) and honest
  recording of the API's fan-out cost for transactions.
- Tests green with HTTP fully mocked.

**Non-Goals:**

- Subscription-state, entitlement, offering, product, or audit-log reads;
  any write operation (create customer, set attributes, block list).
- Server-side incremental sync (the API cannot express one) or change
  data capture of mutated rows (no `updated_at` exists on customers,
  subscriptions, or purchases).
- Scheduled Data Exports (bucket push, dashboard-configured, plan-gated)
  and webhooks — different delivery models, out of scope for a pull
  connector.
- Rate-limit retry/backoff (the orchestrator retries; loads are idempotent
  via `overwrite_partition`) and a shared base class with any other
  connector — the protocol is structural (Decision 7).

## Decisions

1. **Package layout follows the postgres house pattern**: a new
   `src/balt/connectors/revenuecat/` folder with `__init__.py`
   re-exporting `RevenueCatConnector` and the declared `StreamSpec`s,
   `schemas.py` holding the two module-level fixed schemas, `connector.py`
   holding transport, pagination, windowing, projection, ordering, and
   error handling, plus `README.md` and `CHANGELOG.md`. Fixed schemas fit:
   the v2 object shapes are documented and stable, so the connector
   declares a flat subset rather than accepting caller-supplied bindings.
2. **Streams and endpoints.**
   - `subscribers` = full cursor walk of
     `GET /v2/projects/{project_id}/customers?limit=100`, windowed
     client-side on `first_seen_at`. Declared columns: `id` (non-null),
     `first_seen_at`, `last_seen_at`, `last_seen_app_version`,
     `last_seen_country`, `last_seen_platform`,
     `last_seen_platform_version` (last five nullable where the API may
     return null), epoch ms → Arrow `timestamp("us", tz="UTC")`, plus a
     derived `event_date` (date32 from `first_seen_at`) as
     `partition_by=("event_date",)` with the default
     `write_mode="overwrite_partition"`.
   - `transactions` = the customers walk followed by one
     `GET /v2/projects/{project_id}/customers/{customer_id}/purchases?limit=100`
     request per customer (both walks cursor-followed), windowed
     client-side on `purchased_at`. Declared columns: `id` (non-null),
     `customer_id` (non-null), `original_customer_id` (non-null),
     `product_id` (non-null), `purchased_at` (non-null), `quantity`
     (int64), `status`, `store`, `environment`,
     `store_purchase_identifier`, `ownership`, `country` (nullable),
     `revenue_currency`, `revenue_gross` (float64), `revenue_commission`
     (nullable float64), `revenue_tax` (float64), `revenue_proceeds`
     (float64), plus derived `event_date` from `purchased_at` as the
     partition column. Nested `entitlements`, `redemption`, and any other
     undeclared fields are dropped at parse time.
   Alternative for `transactions`: the per-customer **events** log
   (`/customers/{id}/events`, which has `created_at`/`occurred_at`) —
   rejected: it is equally N+1 but emits event envelopes instead of the
   purchase rows teams actually reconcile. Alternative: v1
   `GET /v1/subscribers/{app_user_id}` — rejected: single-record getter, no
   listing either.
3. **Window mapping: exact half-open client-side filtering; no server-side
   date filter exists to use.** Bounds come only from `ExtractWindow`:
   every row's `first_seen_at`/`purchased_at` (epoch ms) is converted to
   tz-aware UTC and kept iff `start <= t < end`. The customers list and the
   per-customer purchases are walked in full because the API offers no
   pruning filter (verified against the OpenAPI spec — Decision list in
   Context). `subscribers` therefore means "customers created within the
   window" and `transactions` means "purchases made within the window" —
   both stable meanings: neither timestamp ever mutates, so reruns are
   stable. Alternative: windowing customers on `last_seen_at` — rejected:
   it mutates on every SDK session, so rows would retroactively leave an
   old window (non-idempotent semantics).
4. **Pagination follows `next_page` verbatim.** After each page, if
   `next_page` is non-null the connector requests
   `https://api.revenuecat.com<next_page-path>?<next_query>` exactly as
   returned — the cursor value is used byte-for-byte and never re-encoded
   (the Airbyte double-encoding loop). `limit=100` is always sent (the API
   clamps rather than rejects, so 100 is the true page size). The same
   helper walks the customers list and each customer's purchases pages.
   Infinite-loop guard: a `next_page` identical to the request just made
   raises describing the repeated cursor instead of spinning.
5. **Buffer-then-emit, then a deterministic sort.** `extract()` collects
   all in-window rows before emitting: a failure on any page — including a
   failure deep in the per-customer fan-out — aborts with zero batches.
   Rows are sorted by the stream's window timestamp first, then by `id`,
   with a normalized sort key ordering NULL before any value (raw tuple
   comparison raises on mixed `None`/`str`), and flushed in
   `_BATCH_ROWS = 10_000` `pa.RecordBatch.from_pylist(rows, schema=spec.schema)`
   slices. API page order is never trusted (no ordering guarantee is
   documented for `/customers`).
6. **Config: `RevenueCatSettings` (`pydantic-settings`) + constructor
   overrides.** `api_key` / `project_id` constructor arguments override
   `BALT_REVENUECAT_API_KEY` / `BALT_REVENUECAT_PROJECT_ID`; a missing
   value raises naming the variable; field descriptions name each variable.
   The key is sent as `Authorization: Bearer sk_...` and never logged or
   embedded in error messages.
7. **Independent duplicate, by house precedent.** No shared base class, no
   cross-imports with any other connector package (postgres/redshift/
   kafka precedent); the protocol is structural (`name`, `streams()`,
   `extract()`), and window semantics come from `src/balt/contracts.py`
   unchanged.
8. **Error translation preserves context.** 401/403 raise naming the
   rejected credential or missing permission (`customer_information:*:read`);
   404 names the configured project id (or customer id) and endpoint; 429
   raises naming the Customer Information domain limit (480 req/min) and
   preserving `Retry-After` from the original response; malformed JSON
   raises describing the parse failure; HTTP-level failures raise with
   status, endpoint, and a body snippet (the secret key is stripped from
   any echoed URL). All of these occur before emission (Decision 5).
9. **Transport: stdlib `urllib.request` + `json` with an injectable
   seam.** The connector calls an HTTP function passed to the constructor
   (`transport=...`), defaulting to the stdlib implementation; tests inject
   a fake returning canned status/body pairs. Alternative: the RevenueCat
   SDK / `requests`/`httpx` — rejected (dependency rule; the SDK is a
   client-side in-app SDK, not a server SDK).
10. **Tests fake HTTP at one seam.** `tests/test_revenuecat_connector.py`
    covers the five mandated cases through `assert_connector_contract`
    plus: multi-page walks emit each matching row once, `next_page` cursors
    are passed through byte-for-byte (including an encoded
    `$RCAnonymousID:...` cursor), the repeated-cursor guard, exact
    half-open boundaries on both timestamps, per-customer fan-out
    (purchases requested for every walked customer, never for none),
    nested-field dropping, drift (added field unchanged; missing declared
    field raises with zero batches), config precedence and env-var
    naming, 401/404/429 error wording, and batching at
    `_BATCH_ROWS = 2`. The contract gate registers a
    `_revenuecat_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py` injecting a populated fake
    transport for the canonical window.

## Risks / Trade-offs

- [The `transactions` fan-out costs one purchases request per customer,
  independent of window size] → accepted because the API offers no
  project-wide purchases list (verified); costs are bounded by
  `limit=100` paging, the 480 req/min domain cap, and the orchestrator's
  window slicing of the *output*. For very large projects the README
  points at Scheduled Data Exports as the volume-appropriate path — that
  is a dashboard-configured push, not something this connector can
  automate.
- [No server-side incremental sync; every extract walks the full customer
  list] → accepted and documented as the API's shape; `first_seen_at`
  windowing keeps the *output* window-correct even though the *fetch* is
  full-state.
- [Rate-limit domain is shared per key across the whole project] → 429s
  surface as chained actionable errors; the orchestrator's idempotent
  retry is the backoff policy (no client-side sleeping loop).
- [Mutations after the window (refunds flipping `status`, transfers
  changing customer ids, hard deletes removing rows)] → re-extracting a
  closed window refreshes the partition under `overwrite_partition`;
  determinism covers unchanged sources, not vendor-side restatement, and
  deleted customers are invisible to any batch pipeline (no deletion feed
  exists) — recorded so operators reconcile by full-refresh, not by
  diffing windows.
- [Full-window materialization in memory] → required for the zero-batch
  guarantee and the deterministic sort (valkey/kafka precedent), bounded by
  the orchestrator's window slicing.
- [No live integration test] → same seam as every other connector: the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None: new files only; no existing behavior changes to deploy or roll back.
The integrator registers the contract-gate factory and archives the change
so `openspec/specs/connectors/revenuecat/spec.md` lands.

## Open Questions

None — endpoints, streams, window mapping, pagination, and error handling
are settled above.
