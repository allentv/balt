# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/square/` with `__init__.py`
      re-exporting `SquareConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.square import
      SquareConnector"`).
- [ ] 1.2 Declare `PAYMENTS_SPEC`, `ORDERS_SPEC`, `CUSTOMERS_SPEC`, and
      `CATALOG_SPEC` in `schemas.py` (module-level frozen `StreamSpec`
      constants, fixed `pa.Schema` with `tz="UTC"` on `created_at`/
      `updated_at`, derived `event_date` in `partition_by` for all four
      streams) and verify with tests that `SquareConnector().streams()`
      returns exactly those four specs and that a schema violating the
      UTC/partition rules is rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the HTTP seam:
      `SquareSettings` (`BALT_SQUARE_ACCESS_TOKEN`,
      `BALT_SQUARE_BASE_URL`, `BALT_SQUARE_LOCATION_IDS`,
      `BALT_SQUARE_API_VERSION`), constructor-first precedence, base-URL
      normalization (scheme required, trailing slash and trailing `/v2`
      stripped), request headers (`Authorization: Bearer`,
      `Square-Version`, `Content-Type: application/json` on POSTs)
      behind the injectable `transport=` seam, and chained error
      translation (connection failures → `ConnectionError`, 401/403 →
      actionable authentication error carrying the API `category`/
      `code`, 429 → actionable error with `RATE_LIMIT_ERROR`/
      `RATE_LIMITED`, other non-2xx → endpoint + status + first
      `errors[]` detail, non-JSON body → `ValueError` naming the
      endpoint) — verify with tests: env-only resolution, constructor
      overrides env, missing config names `BALT_SQUARE_ACCESS_TOKEN`,
      URL normalization, 401/429 translation without retry, unreachable
      host preserves the original failure.
- [ ] 2.2 Implement the windowed cursor pipeline per design.md:
      exact client-side `[start, end)` re-check on `created_at` with
      null-window-time exclusion; per-stream request construction —
      `payments` `begin_time`/`end_time`/`sort_field=CREATED_AT`/
      `sort_order=ASC`/`limit=100` walked once per location (locations
      from `BALT_SQUARE_LOCATION_IDS` or `GET /v2/locations`),
      `orders` `date_time_filter.created_at` + paired `CREATED_AT`/`ASC`
      sort with `location_ids` chunked to 10 and `limit=1000`,
      `customers` `query.filter.created_at` with `limit=100`,
      `catalog` exclusive `begin_time` set to start minus 1 ms with
      `limit=1000`; forward-only cursor loop terminating on an absent
      cursor with an otherwise unchanged request; per-page
      declared-column presence check with zero-batch failure;
      projection onto declared columns only; RFC 3339 timestamp parsing;
      final `(created_at, id)` sort; 10,000-row batch slices — verify
      with tests: query/body construction for all four streams including
      the 1 ms backoff, boundary records kept/dropped, per-location
      iteration, >10-location chunking, cursor termination, batching at
      `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_square_connector.py` with a canned transport
      covering the five required cases (populated window for all four
      streams via `assert_connector_contract`, empty window yielding
      zero batches with `spec.schema`, idempotent rerun producing
      identical batches, error handling for missing config / 401 / 429
      with the `RATE_LIMITED` code / malformed JSON body, schema drift:
      an extra source field leaves the stream unchanged and a declared
      column missing from every record raises naming stream/column with
      zero batches) plus pagination termination and header construction
      — verify `pytest tests/test_square_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `SquareConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting
      `BALT_SQUARE_ACCESS_TOKEN` and monkeypatching the transport seam
      with a populated fake for all four streams — verify the gate
      collects `SquareConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Expand `src/balt/connectors/square/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the four
      `BALT_SQUARE_*` variables; personal access token vs OAuth token
      guidance; production/sandbox base URLs; the
      `payments`/`orders`/`customers`/`catalog` streams with their
      window fields and declared columns; per-location and chunked
      pagination behavior; usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the
      README's usage snippet imports names that exist and names the
      env vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-square-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/square/spec.md` exists afterwards.
