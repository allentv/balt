# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/convertkit/` with the house layout —
      `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed
      `pa.Schema`/`StreamSpec` constants `SUBSCRIBERS_SPEC` and
      `CAMPAIGNS_SPEC` (every timestamp `tz="UTC"`, derived `event_date`,
      `partition_by=("event_date",)`, default `overwrite_partition`) and
      `connector.py` holds `ConvertKitConnector` with a module docstring
      documenting the endpoint, auth, and env vars (per design.md Decision
      1) — verify all five files exist, `python -c "from
      balt.connectors.convertkit import ConvertKitConnector"` succeeds,
      and `StreamSpec` construction raises on non-UTC timestamps.
- [ ] 1.2 Implement config resolution and stream declaration per design.md
      Decision 7: `ConvertKitSettings` (`pydantic-settings`, `api_key` ↔
      `BALT_CONVERTKIT_API_KEY`), constructor `api_key` override, missing
      value raising with the variable's name, `streams()` returning exactly
      the declared specs, and unknown-stream lookup raising with the
      declared names — verify with tests: env used when constructor omits,
      constructor overrides env, missing config names
      `BALT_CONVERTKIT_API_KEY`, unknown stream lists declared streams.
- [ ] 1.3 Write `README.md` documenting the v4 endpoints and window
      mapping (subscribers' day-padded server filter plus client-side
      half-open check; campaigns' client-side-only filtering), the
      `X-Kit-Api-Key` auth note, an environment-variables table
      (`BALT_CONVERTKIT_API_KEY` with constructor override), the stream
      schemas, and a usage snippet with `ExtractWindow`; seed
      `CHANGELOG.md` with the initial revision entry — verify the table
      names every env var from task 1.2 and the snippet imports names that
      exist.

## 2. Windowed extraction and projection

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md Decisions 2–4: `GET https://api.kit.com/v4/subscribers`
      with `status=all`, `sort_field=created_at`, `sort_order=asc`,
      `per_page=500`, day-padded `created_after`/`created_before` derived
      from the window; `GET /v4/broadcasts` with `per_page=500`; both with
      the `X-Kit-Api-Key` header and no key in any URL — verify with a
      test asserting the fake transport receives the expected URLs, the
      header, and window-derived parameters, and that the key appears only
      in the header.
- [ ] 2.2 Implement cursor pagination, client-side half-open filtering,
      spec-driven projection, ordering, and batching per design.md
      Decisions 5–8: follow `pagination.has_next_page`/`end_cursor` until
      exhausted; re-check every `created_at` against `[start, end)` (server
      date filters padded, never trusted for exactness); declared column
      absent from the window's records raises naming stream/column with
      zero batches; undeclared fields never read; rows sorted by
      `(created_at, id)`; `from_pylist` slices of `_BATCH_ROWS = 10_000` —
      verify with the five-case suite here: populated window via
      `assert_connector_contract(ConvertKitConnector(...), window)`, empty
      window yielding zero batches with `spec.schema`, idempotent rerun
      emitting identical batches in identical order, plus boundary records
      kept/dropped at start/end, multi-cursor windows emitting all records,
      campaigns filtered client-side, deterministic ordering under shuffled
      page order, schema drift (extra response fields leave the schema
      unchanged; declared field missing raises with zero batches), and
      batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Parse ISO-8601 timestamps to tz-aware UTC microseconds and derive
      `event_date` from `created_at` — verify with a test: a
      `created_at` of `2026-05-04T11:43:55Z` round-trips to the exact UTC
      timestamp and date in the emitted batch.

## 3. Error handling

- [ ] 3.1 Implement failure translation per design.md Decision 7: non-2xx
      responses raise `ConvertKitAPIError` with status, endpoint, and body
      snippet (401/403 surfacing the API's error text), malformed JSON
      raises with parse context, and `urllib` URL errors become chained
      `ConnectionError("convertkit connection failed: …")` preserving the
      original — verify with the fifth mandated case: each failure mode
      raises the expected type/message and a failed extract emits zero
      batches.

## 4. Contract gate

- [ ] 4.1 Register a `_convertkit_contract_case` factory in `_FACTORIES`
      of `tests/test_connector_contract_gate.py`, monkeypatching the
      transport seam with populated fixtures — verify the gate collects
      `ConvertKitConnector` and its canonical-window contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
