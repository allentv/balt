# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/shopify/` with `__init__.py`
      re-exporting `ShopifyConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.shopify import
      ShopifyConnector"`).
- [ ] 1.2 Declare `ORDERS_SPEC`, `PRODUCTS_SPEC`, and `CUSTOMERS_SPEC`
      in `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on every timestamp column, money
      columns as strings, list columns as `pa.list_(pa.string())`,
      derived `event_date` in `partition_by` for all three streams) and
      verify with tests that `ShopifyConnector().streams()` returns
      exactly those three specs and that a schema violating the
      UTC/partition rules is rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution, the POST transport seam, and
      auth headers: `ShopifySettings` (`BALT_SHOPIFY_SHOP`,
      `BALT_SHOPIFY_ACCESS_TOKEN`), constructor-first precedence, shop
      normalization (strip scheme/trailing slash), the pinned
      `https://<shop>/admin/api/2026-10/graphql.json` endpoint,
      `X-Shopify-Access-Token` on every request, a `transport=` seam
      taking `(url, headers, body)` with a stdlib `urllib` default, and
      chained error translation (connection failures →
      `ConnectionError`, HTTP 401/403 → actionable authentication error,
      malformed JSON body → `ValueError`) — verify with tests:
      env-only resolution, constructor overrides env, missing config
      names `BALT_SHOPIFY_SHOP`/`BALT_SHOPIFY_ACCESS_TOKEN`, the
      request carries the token header and pinned version URL,
      unreachable host preserves the original failure.
- [ ] 2.2 Implement the windowed cursor pipeline per design.md: quoted
      `updated_at:>='…' updated_at:<'…'` search pre-filter with
      ISO-8601 UTC bounds, `sortKey: UPDATED_AT` ascending, `first=250`
      forward cursor loop on `pageInfo.endCursor`/`hasNextPage`,
      `errors`-array inspection on every HTTP-200 body (`THROTTLED`/
      `MAX_COST_EXCEEDED` raised with `extensions` details, no retry),
      the 25,000-node cap check driving midpoint window splitting (max
      depth 32, actionable error naming the window), exact client-side
      `[start, end)` re-check, id deduplication of re-delivered nodes,
      per-page declared-column presence check with zero-batch failure,
      projection onto declared columns only, strict timestamp parsing
      with null-window-time exclusion, final `(updated_at, id)` sort,
      and 10,000-row batch slices — verify with tests: query-string
      construction for all three streams, boundary records kept/dropped,
      split at `_MAX_PAGE_NODES=2` emits each record exactly once,
      a re-delivered node is emitted once, batching at
      `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_shopify_connector.py` with a canned
      transport covering the five required cases (populated window for
      all three streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      rejected token / `THROTTLED` body with no retry / malformed JSON
      body, schema drift: an extra source field leaves the stream
      unchanged and a declared column missing from every node of a page
      raises naming stream/column with zero batches) plus pagination
      termination and header/query construction — verify
      `pytest tests/test_shopify_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `ShopifyConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the two
      `BALT_SHOPIFY_*` variables and monkeypatching the transport seam
      with a populated fake for all three streams — verify the gate
      collects `ShopifyConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Expand `src/balt/connectors/shopify/README.md` (install note
      — no extra required, plain `pip install balt-etl`; the two
      `BALT_SHOPIFY_*` variables; required scopes `read_orders` +
      `read_all_orders` for orders older than 60 days, `read_products`,
      `read_customers`, plus protected-customer-data access for
      name/email/phone; the `orders`/`products`/`customers` streams with
      their window field and declared columns; pre-filter/cursor/
      cap-split behavior; the `2026-10` version pin and upgrade note;
      usage snippet with `ExtractWindow`) and seed `CHANGELOG.md` with
      the initial revision entry — verify the README's usage snippet
      imports names that exist and names the env vars implemented in
      task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-shopify-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/shopify/spec.md` exists afterwards.
