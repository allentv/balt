# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/mailgun/` with the house layout —
      `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level
      fixed `pa.Schema`/`StreamSpec` constants `EVENTS_SPEC` and
      `MESSAGES_SPEC` (every timestamp `tz="UTC"`, derived `event_date`,
      `partition_by=("event_date",)`, default `overwrite_partition`) and
      `connector.py` holds `MailgunConnector` with a module docstring
      documenting the endpoints, auth, and env vars (per design.md
      Decision 1) — verify all five files exist, `python -c "from
      balt.connectors.mailgun import MailgunConnector"` succeeds, and
      `StreamSpec` construction raises on non-UTC timestamps.
- [ ] 1.2 Implement config resolution and stream declaration per design.md
      Decision 7: `MailgunSettings` (`pydantic-settings`, `api_key` ↔
      `BALT_MAILGUN_API_KEY`, `domain` ↔ `BALT_MAILGUN_DOMAIN`, `api_base`
      ↔ `BALT_MAILGUN_API_BASE` default `https://api.mailgun.net`),
      constructor overrides, missing values raising with the variable's
      name, `streams()` returning exactly the declared specs, and
      unknown-stream lookup raising with the declared names — verify with
      tests: env used when constructor omits, constructor overrides env,
      missing config names `BALT_MAILGUN_DOMAIN`/`BALT_MAILGUN_API_KEY`,
      unknown stream lists declared streams.
- [ ] 1.3 Write `README.md` documenting the Events/Messages endpoints and
      window mapping (second-padded `begin`/`end` plus client-side
      half-open check), the HTTP Basic `api:<key>` auth note (key never in
      URLs), an environment-variables table (`BALT_MAILGUN_API_KEY`,
      `BALT_MAILGUN_DOMAIN`, `BALT_MAILGUN_API_BASE` with constructor
      overrides and the EU URL), the stream schemas, the ≥3-day events
      retention note, and a usage snippet with `ExtractWindow`; seed
      `CHANGELOG.md` with the initial revision entry — verify the table
      names every env var from task 1.2 and the snippet imports names that
      exist.

## 2. Windowed extraction and projection

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md Decisions 2–3: `GET {api_base}/v3/{domain}/events` with
      `begin=<floor(start) s>`, `end=<ceil(end) s>`, `ascending=yes`,
      `limit=300`; `GET {api_base}/v3/{domain}/messages` with the same
      padded `begin`/`end` and a fixed page limit; both with
      `Authorization: Basic base64("api:<key>")` and no key in any URL —
      verify with a test asserting the fake transport receives the
      expected URLs, the Basic header, and window-derived bounds, and that
      the key appears only in the header.
- [ ] 2.2 Implement `paging.next` pagination, client-side half-open
      filtering, spec-driven projection, ordering, and batching per
      design.md Decisions 4–6: follow `paging.next` verbatim until absent
      (never re-encode, never loop on a repeated URL); re-check every
      `timestamp` against `[start, end)` so the API's inclusive bounds
      cannot widen the window; nested `message.headers` projected onto the
      declared flat columns; declared column absent from the window's
      records raises naming stream/column with zero batches; rows sorted
      by `(timestamp, id)`; `from_pylist` slices of `_BATCH_ROWS = 10_000`
      — verify with the five-case suite here: populated window via
      `assert_connector_contract(MailgunConnector(...), window)` for both
      streams, empty window yielding zero batches with `spec.schema`,
      idempotent rerun emitting identical batches in identical order, plus
      boundary records kept/dropped at start/end, multi-page windows
      emitting all records via `paging.next`, header projection,
      deterministic ordering under shuffled page order, schema drift (extra
      response fields leave the schema unchanged; declared field missing
      raises with zero batches), and batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Parse fractional epoch-second timestamps to tz-aware UTC
      microseconds and derive `event_date` from the record timestamp —
      verify with a test: a `timestamp` of `1529692198.641821` round-trips
      to the exact UTC timestamp and date in the emitted batch.

## 3. Error handling

- [ ] 3.1 Implement failure translation per design.md Decision 7: non-2xx
      responses raise `MailgunAPIError` with status, endpoint, and body
      snippet (401 bad key, 404 unknown domain surfacing Mailgun's
      message), malformed JSON raises with parse context, and `urllib` URL
      errors become chained `ConnectionError("mailgun connection failed:
      …")` preserving the original — verify with the fifth mandated case:
      each failure mode raises the expected type/message and a failed
      extract emits zero batches.

## 4. Contract gate

- [ ] 4.1 Register a `_mailgun_contract_case` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the
      transport seam with populated fixtures — verify the gate collects
      `MailgunConnector` and its canonical-window contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
