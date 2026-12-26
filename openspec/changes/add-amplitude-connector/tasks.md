# Tasks

## 1. Scaffolding, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/amplitude/` with the required layout
      — `__init__.py` (public re-exports only), `schemas.py`,
      `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the
      module-level frozen `StreamSpec` for `events` (`event_time`,
      `server_upload_time`, `event_name`, `user_id`, `device_id`, `uuid`,
      `session_id`, `platform`, `event_properties`, `user_properties`,
      `insert_id`, `event_date`) with tz="UTC" timestamps, nullable
      documented-optional columns, `partition_by=("event_date",)`, and
      default `write_mode="overwrite_partition"` (design Decisions 1, 6,
      9) — verify all five files exist, `python -c "from
      balt.connectors.amplitude import AmplitudeConnector"` succeeds, and
      `StreamSpec` construction rejects a non-UTC `event_time`.
- [ ] 1.2 Map configuration to a `pydantic-settings` `BaseSettings` class
      (`AmplitudeSettings`: `api_key` ↔ `BALT_AMPLITUDE_API_KEY`,
      `secret_key` ↔ `BALT_AMPLITUDE_SECRET_KEY`, `host` ↔ optional
      `BALT_AMPLITUDE_HOST` defaulting to `https://amplitude.com`, every
      field description naming its variable), implement constructor-over-
      env resolution and `streams()`/unknown-stream rejection (design
      Decision 7) — verify with tests in
      `tests/test_amplitude_connector.py`: settings construct from env,
      env used when constructor omits, constructor overrides env, missing
      config names the `BALT_...` variable, unknown stream lists the
      declared streams.
- [ ] 1.3 Write `README.md` documenting the Export API endpoint and
      hour-slice window mapping (inclusive UTC hours selected by
      `server_upload_time`, exact client-side `[start, end)` trim,
      `event_time` outside-window caveat, ~2-hour export delay, 404 =
      empty hour, 365-day span limit), Basic auth (`api_key:secret_key`),
      every `BALT_AMPLITUDE_*` variable in an `## Environment variables`
      table (including the EU host), the `events` stream schema, an
      `## API reference` section linking
      `https://amplitude.com/docs/apis/analytics/export` and
      `https://amplitude.com/docs/apis/authentication`, and a usage
      example with `ExtractWindow` — verify the usage snippet imports
      names that exist and names the env vars implemented in task 1.2;
      seed `CHANGELOG.md` with the initial revision entry — verify its
      first entry describes the `events` stream.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and authenticated request
      construction (`GET <host>/api/2/export?start=<YYYYMMDDTHH>&end=<YYYYMMDDTHH>`
      with `Authorization: Basic`) — verify with a test asserting the
      fake transport receives the expected URL and header for a window.
- [ ] 2.2 Implement window → hour-slice derivation from `ExtractWindow`
      only (floor start hour, ceil end hour, consecutive inclusive UTC
      slices, never wall clock), the ≤ 365-day span guard with an
      actionable error, per-slice requests, and 404 treated as an empty
      slice (design Decisions 3 and 4) — verify with tests: exact slice
      list for a sub-hour window, historical window independent of now,
      404 slice skipped and the rest continued, all-404 window yields zero
      batches, over-span window raises before any request.
- [ ] 2.3 Implement ZIP/gzip/JSONL decoding per slice — validate each
      200 body as a ZIP archive, skip directory entries, parse every `.gz`
      member line by line as one JSON event, and raise naming the payload
      failure on a malformed archive, gzip member, or JSON line before any
      batch exists (design Decision 5) — verify with tests: a multi-file
      archive contributes every event line exactly once, corrupt payload
      raises with zero batches.
- [ ] 2.4 Implement projection and the exact half-open filter on
      `server_upload_time` (ISO-8601 → tz-aware UTC, then
      `start <= t < end`), documented-optional fields → NULL when absent
      (`user_id`, `device_id`, `uuid`), `session_id == -1` → NULL,
      always-present field missing raises naming stream/field with zero
      batches, undeclared event keys ignored, `event_properties`/
      `user_properties` rendered as compact JSON with sorted keys
      (design Decision 6) — verify with tests: boundary events
      kept/dropped at both ends, optional-field NULLs, `-1` mapping,
      drift cases (extra keys leave the stream unchanged; missing
      `event_type` raises with zero batches), canonical JSON rendering.
- [ ] 2.5 Implement the buffer → sort
      (`server_upload_time`, `event_time`, `event_name`, `insert_id`,
      `uuid`; absent optional keys as empty string) → `_BATCH_ROWS =
      10_000` batch emission path (design Decisions 5 and 9) — verify
      with tests: deterministic order under shuffled input, batch schemas
      equal `spec.schema`.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for 401/403 (bad or blocked
      credentials), 400 (invalid range or oversized export), 429 (raised,
      never retried in place), 5xx/504, transport failures, and unexpected
      payload types (design Decision 8) — verify with tests: each failure
      mode raises the expected error type including status and response
      detail, and no batch is emitted from a failed response.

## 4. Contract acceptance tests

- [ ] 4.1 Cover the populated-window case through
      `assert_connector_contract(AmplitudeConnector(...), window)` with a
      fake transport serving an in-memory ZIP of sanitized fixtures —
      verify the contract test passes.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema`.
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same
      window emit identical batches in identical order.
- [ ] 4.4 Cover schema drift — verify: an undeclared key added to an
      exported event leaves the stream unchanged, and a declared
      always-present field missing from an event raises with zero batches
      emitted.
- [ ] 4.5 Register an `_amplitude_contract_case` factory in `_FACTORIES`
      of `tests/test_connector_contract_gate.py`, monkeypatching env
      credentials and the transport seam with a populated fake — verify
      the gate collects `AmplitudeConnector` and its canonical-window
      contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes with no new findings.
- [ ] 5.2 `pyrefly check src tests` passes with no new findings.
- [ ] 5.3 `pytest -m "not integration"` passes, including
      `tests/test_connector_contract_gate.py` discovering the new
      connector.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/amplitude/spec.md`.
