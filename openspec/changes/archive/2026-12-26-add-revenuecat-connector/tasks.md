# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/revenuecat/` with the
      required layout — `__init__.py` (public re-exports of
      `RevenueCatConnector` and the declared `StreamSpec`s),
      `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`:
      `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec`
      constants for `subscribers` and `transactions` (tz="UTC"
      timestamps, derived `event_date` date32, `partition_by=("event_date",)`,
      default `overwrite_partition`) and `connector.py` holds
      `RevenueCatConnector` with a module docstring documenting the v2
      endpoints, Bearer auth, and env vars — verify all five files exist,
      `python -c "from balt.connectors.revenuecat import RevenueCatConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC
      timestamps
- [x] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`RevenueCatSettings`: `api_key` ↔
      `BALT_REVENUECAT_API_KEY`, `project_id` ↔
      `BALT_REVENUECAT_PROJECT_ID`, every field carrying a description
      naming its variable) and implement config resolution,
      constructor-overrides-environment precedence, missing-value errors
      naming the `BALT_...` variable, `streams()`, and unknown-stream
      lookup — verify with tests: settings construct directly from env,
      env used when constructor omits, constructor overrides env, missing
      config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting the two v2 endpoints and the
      window mapping (no server-side date filter exists; full cursor walk
      plus exact client-side `[start, end)` on `first_seen_at`/
      `purchased_at`; the `transactions` per-customer fan-out and its
      cost; Scheduled Data Exports as the volume alternative), Bearer
      auth and
      both `BALT_REVENUECAT_*` variables in an `## Environment variables`
      table (variable, purpose, required, constructor override), the
      `subscribers` and `transactions` stream schemas, the 480 req/min
      Customer Information rate limit, and an `## API reference` section
      linking `https://www.revenuecat.com/docs/api-v2` and
      `https://www.revenuecat.com/docs/projects/authentication`, plus a
      usage example showing `extract()` called with an `ExtractWindow`
      — verify: the table names each environment variable implemented in
      task 1.2 and the example imports names that exist — and seed
      `CHANGELOG.md` with the initial revision entry (endpoints, streams,
      and layout introduced by this change)

## 2. Transport, pagination, and configuration requests

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md: `GET https://api.revenuecat.com/v2/projects/{project_id}/customers`
      with `limit=100`, `Authorization: Bearer <sk_...>` — verify with
      tests: the fake transport receives the expected URL, `limit`, and
      Authorization header, and the secret key is stripped from any
      echoed URL in errors
- [x] 2.2 Implement cursor walking per design.md Decision 4: follow each
      response's `next_page` path+query byte-for-byte (cursor never
      re-encoded), `limit=100` on every page, and a repeated-cursor guard
      raising instead of looping — verify with tests: a multi-page walk
      follows every cursor exactly once, an encoded `$RCAnonymousID:...`
      cursor is passed through unmodified (no double encoding), and a
      `next_page` equal to the request just made raises naming the
      repeated cursor

## 3. Windowed extraction and projection

- [x] 3.1 Implement `subscribers` per design.md Decision 2–3: full
      customers walk, exact client-side half-open filter on `first_seen_at`
      (epoch ms → tz-aware UTC, bounds only from `ExtractWindow`),
      projection onto the declared columns with nested
      `active_entitlements`/`attributes`/`experiment` and `object`/
      `project_id` markers dropped, declared-missing-field raising naming
      stream/field with zero batches, deterministic sort by
      (`first_seen_at`, `id`) with NULLs first, buffer-then-emit in
      `_BATCH_ROWS = 10_000` slices — verify with tests: half-open
      boundaries at `start` and `end`, out-of-window customers excluded,
      nested fields dropped, drift (added API field unchanged; missing
      declared field raises with zero batches), failure on a later page
      emits zero batches, batching at `_BATCH_ROWS = 2`
- [x] 3.2 Implement `transactions` per design.md Decision 2: customers
      walk followed by `GET /v2/projects/{project_id}/customers/{customer_id}/purchases`
      (`limit=100`, cursor-walked) for every walked customer, exact
      client-side half-open filter on `purchased_at`, projection onto the
      declared columns (revenue sub-object flattened to the declared
      `revenue_*` columns, `purchased_at`/epoch-ms conversion), sort by
      (`purchased_at`, `id`) with NULLs first — verify with tests: a
      purchase exactly at `end` is excluded, purchases requested for every
      walked customer, revenue columns populated per the documented shape,
      and multi-customer fixtures emit each matching purchase exactly once
- [x] 3.3 Write `tests/test_revenuecat_connector.py` covering the five
      mandated cases — populated window via
      `assert_connector_contract(RevenueCatConnector(...), window)` on
      both streams, empty window (zero-row extract with `spec.schema`),
      idempotent rerun (identical batches in identical order), error
      handling (401 naming the rejected credential, 404 naming the
      project id, 429 naming the 480 req/min domain limit and preserving
      `Retry-After`, malformed JSON), and schema drift (added field
      unchanged; declared field missing raises with zero batches) —
      verify `pytest tests/test_revenuecat_connector.py` passes

## 4. Error handling and contract gate

- [x] 4.1 Implement error translation per design.md Decision 8: 401/403
      naming credential/permission, 404 naming the configured project id
      and endpoint, 429 naming the Customer Information rate limit with
      the original response preserved, HTTP failures with status,
      endpoint, and body snippet — verify with tests: each failure mode
      raises the expected message and zero batches are emitted
- [x] 4.2 Register a `RevenueCatConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, injecting a fake transport
      with populated fixtures for the canonical window — verify the gate
      collects `RevenueCatConnector` and its canonical-window contract
      passes

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes.
- [x] 5.2 `pyrefly check src tests` passes.
- [x] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/revenuecat/spec.md`.
