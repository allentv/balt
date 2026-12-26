# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/iterable/` with the house layout —
      `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level
      fixed `pa.Schema`/`StreamSpec` constants `CAMPAIGNS_SPEC` and
      `CATALOG_ITEMS_SPEC` (every timestamp `tz="UTC"`, derived
      `event_date`, `partition_by=("event_date",)`, default
      `overwrite_partition`) and `connector.py` holds `IterableConnector`
      with a module docstring documenting the endpoints, auth, and env
      vars (per design.md Decision 1) — verify all five files exist,
      `python -c "from balt.connectors.iterable import IterableConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC
      timestamps.
- [ ] 1.2 Implement config resolution and stream declaration per design.md
      Decisions 3 and 8: `IterableSettings` (`pydantic-settings`,
      `api_key` ↔ `BALT_ITERABLE_API_KEY`, `base_url` ↔
      `BALT_ITERABLE_BASE_URL` default `https://api.iterable.com`),
      constructor overrides, missing key raising with the variable's name,
      the `catalogs={"<stream>": "<catalog-name>"}` binding with the fixed
      `campaigns` spec plus one `catalog_items` spec per entry, and
      unknown-stream lookup raising with the declared names — verify with
      tests: env used when constructor omits, constructor overrides env,
      missing config names `BALT_ITERABLE_API_KEY`, binding produces one
      spec per catalog, unknown stream lists declared streams.
- [ ] 1.3 Write `README.md` documenting the endpoints and window mapping
      (campaigns ascending-`createdAt` sort with early page stop; catalog
      items full-scan with client-side half-open check), the `Api-Key`
      header auth note, an environment-variables table
      (`BALT_ITERABLE_API_KEY`, `BALT_ITERABLE_BASE_URL` with constructor
      overrides and the EU URL), the stream schemas and catalog binding,
      and a usage snippet with `ExtractWindow`; seed `CHANGELOG.md` with
      the initial revision entry — verify the table names every env var
      from task 1.2 and the snippet imports names that exist.

## 2. Windowed extraction and projection

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md Decisions 2–4: `GET {base}/api/campaigns` with `page`,
      `pageSize=1000`, `sort=+createdAt`; `GET
      {base}/api/catalogs/{catalogName}/items` with `page`/`pageSize`
      (catalog name path-quoted); both with the `Api-Key` header and no
      key in any URL — verify with a test asserting the fake transport
      receives the expected URLs, header, and parameters, and that the key
      appears only in the header.
- [ ] 2.2 Implement pagination, early stop, client-side half-open
      filtering, spec-driven projection, ordering, and batching per
      design.md Decisions 4–7: campaigns follow `nextPageUrl` verbatim and
      stop at the first page whose earliest `createdAt` is at or after
      `window.end`; catalog items page `page`/`pageSize` to exhaustion;
      every record's window timestamp (`createdAt`/`lastModified`, epoch
      ms) is re-checked against `[start, end)`; declared column absent
      from the window's records raises naming stream/column with zero
      batches; undeclared fields never read; rows sorted by
      `(created_at, id)` for campaigns and `item_id` for catalog items;
      `from_pylist` slices of `_BATCH_ROWS = 10_000` — verify with the
      five-case suite here: populated window via
      `assert_connector_contract(IterableConnector(...), window)` for
      `campaigns` and a bound `catalog_items` stream, empty window
      yielding zero batches with `spec.schema`, idempotent rerun emitting
      identical batches in identical order, plus boundary records
      kept/dropped at start/end, multi-page windows emitting all records,
      paging stopping at window end (no request beyond it), deterministic
      ordering under shuffled page order, schema drift (extra response
      fields leave the schema unchanged; declared field missing raises
      with zero batches), and batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Parse epoch-millisecond timestamps to tz-aware UTC microseconds,
      flatten the declared snake_case columns from Iterable's camelCase
      fields (`campaignState` → `campaign_state`, etc.), render `labels`
      and catalog `value` as compact JSON strings, and derive `event_date`
      from the window timestamp — verify with a test: a `createdAt` of
      `1704067200000` round-trips to `2024-01-01T00:00:00+00:00` and the
      expected date.

## 3. Error handling

- [ ] 3.1 Implement failure translation per design.md Decision 8: non-2xx
      responses raise `IterableAPIError` with status, endpoint, and body
      snippet (403 bad/under-scoped key, 404 missing catalog surfacing the
      API's `code`/`msg`), malformed JSON raises with parse context, and
      `urllib` URL errors become chained
      `ConnectionError("iterable connection failed: …")` preserving the
      original — verify with the fifth mandated case: each failure mode
      raises the expected type/message and a failed extract emits zero
      batches.

## 4. Contract gate

- [ ] 4.1 Register an `_iterable_contract_case` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the
      transport seam with populated fixtures — verify the gate collects
      `IterableConnector` and its canonical-window contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
