# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/sendgrid/` with the house layout —
      `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level
      fixed `pa.Schema`/`StreamSpec` constants `MESSAGES_SPEC`,
      `STATS_SPEC`, and `BOUNCES_SPEC` (every timestamp `tz="UTC"`,
      `STATS_SPEC` partitioned on its `date` column, the others on derived
      `event_date`, default `overwrite_partition`) and `connector.py`
      holds `SendGridConnector` with a module docstring documenting the
      endpoints, auth, and env vars (per design.md Decision 1) — verify
      all five files exist, `python -c "from balt.connectors.sendgrid
      import SendGridConnector"` succeeds, and `StreamSpec` construction
      raises on non-UTC timestamps.
- [ ] 1.2 Implement config resolution and stream declaration per design.md
      Decision 7: `SendGridSettings` (`pydantic-settings`, `api_key` ↔
      `BALT_SENDGRID_API_KEY`, `base_url` ↔ `BALT_SENDGRID_BASE_URL`
      default `https://api.sendgrid.com`), constructor overrides, missing
      key raising with the variable's name, `streams()` returning exactly
      the declared specs, and unknown-stream lookup raising with the
      declared names — verify with tests: env used when constructor
      omits, constructor overrides env, missing config names
      `BALT_SENDGRID_API_KEY`, unknown stream lists declared streams.
- [ ] 1.3 Write `README.md` documenting the three endpoints and window
      mapping (messages `last_event_time BETWEEN` query with recursive
      time-slicing for full coverage; stats day rows keyed at UTC
      midnight; bounces inclusive `start_time`/`end_time` plus client-side
      half-open check), the `Authorization: Bearer` auth note and Email
      Activity feature requirement, an environment-variables table
      (`BALT_SENDGRID_API_KEY`, `BALT_SENDGRID_BASE_URL` with constructor
      overrides and the EU URL), the stream schemas, and a usage snippet
      with `ExtractWindow`; seed `CHANGELOG.md` with the initial revision
      entry — verify the table names every env var from task 1.2 and the
      snippet imports names that exist.

## 2. Windowed extraction and projection

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md Decisions 2–4: `GET {base}/v3/messages` with the
      URL-encoded `query=last_event_time BETWEEN TIMESTAMP …` filter and
      `limit=1000`; `GET {base}/v3/stats` with
      `aggregated_by=day&start_date&end_date` derived from the window;
      `GET {base}/v3/suppression/bounces` with second-padded
      `start_time`/`end_time`, `limit=500`, `offset`; all with
      `Authorization: Bearer <key>` and no key in any URL — verify with a
      test asserting the fake transport receives the expected URLs,
      header, and window-derived bounds, and that the key appears only in
      the header.
- [ ] 2.2 Implement messages time-slicing per design.md Decision 2: fetch
      a sub-range, treat a short page as a leaf applying the half-open
      filter, bisect at `mid = (qs + qe) // 2` on exactly `limit` rows
      with left-exclusive/right-inclusive boundary handling so records
      appear exactly once, and raise naming the stream and sub-range when
      a full page no longer splits — verify with tests: a fixture needing
      3 splits emits every in-window record exactly once in the declared
      order, a full page at a single-millisecond sub-range raises with
      zero batches, and boundary records at `start`/`end` are kept/dropped.
- [ ] 2.3 Implement bounces offset pagination, stats day mapping, and
      client-side half-open filtering for all three streams per design.md
      Decisions 3–6: bounces pages `offset += 500` until a short page;
      stats rows kept iff their UTC midnight lies in `[start, end)` with
      metrics flattened from `stats[0]`; every record re-checked against
      `[start, end)` regardless of inclusive API bounds; declared column
      (including a declared metric) absent raises naming stream/column
      with zero batches; rows ordered by `(last_event_time, msg_id)`,
      `date`, and `(created, email)` respectively; `from_pylist` slices of
      `_BATCH_ROWS = 10_000` — verify with the five-case suite here:
      populated window via
      `assert_connector_contract(SendGridConnector(...), window)` for all
      three streams, empty window yielding zero batches with
      `spec.schema`, idempotent rerun emitting identical batches in
      identical order, plus inclusive-boundary keep/drop on bounces,
      offset paging to a short page, stats date-window mapping and metric
      flattening, deterministic ordering under shuffled pages, schema
      drift (extra response fields leave the schema unchanged; declared
      field or metric missing raises with zero batches), and batching at
      `_BATCH_ROWS = 2`.
- [ ] 2.4 Parse `last_event_time`/`created` (epoch) and stats `date`
      (`YYYY-MM-DD`) to tz-aware UTC values, deriving `event_date` where
      declared — verify with a test: `created` of `1700000000` round-trips
      to `2023-11-14T22:13:20+00:00` and `date` of `2016-08-19` emits the
      expected day.

## 3. Error handling

- [ ] 3.1 Implement failure translation per design.md Decision 7: non-2xx
      responses raise `SendGridAPIError` with status, endpoint, and the
      `errors[]` body snippet (a 403 on `/v3/messages` naming the endpoint
      for the missing Email Activity feature), malformed JSON raises with
      parse context, and `urllib` URL errors become chained
      `ConnectionError("sendgrid connection failed: …")` preserving the
      original — verify with the fifth mandated case: each failure mode
      raises the expected type/message and a failed extract emits zero
      batches.

## 4. Contract gate

- [ ] 4.1 Register a `_sendgrid_contract_case` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the
      transport seam with populated fixtures — verify the gate collects
      `SendGridConnector` and its canonical-window contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
