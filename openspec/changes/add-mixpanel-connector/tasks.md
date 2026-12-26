# Tasks

## 1. Scaffolding, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/mixpanel/` with the required layout —
      `__init__.py` (public re-exports only), `schemas.py`,
      `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the
      module-level frozen `StreamSpec` for `events` (`event`, `time`,
      `distinct_id`, `insert_id`, `session_id` nullable, `properties`,
      `event_date`) with tz="UTC" `time`, `partition_by=("event_date",)`,
      and default `write_mode="overwrite_partition"` (design Decisions 1,
      6, 9) — verify all five files exist, `python -c "from
      balt.connectors.mixpanel import MixpanelConnector"` succeeds, and
      `StreamSpec` construction rejects a non-UTC `time`.
- [ ] 1.2 Map configuration to a `pydantic-settings` `BaseSettings` class
      (`MixpanelSettings`: `username` ↔ `BALT_MIXPANEL_USERNAME`,
      `secret` ↔ `BALT_MIXPANEL_SECRET`, `project_id` ↔
      `BALT_MIXPANEL_PROJECT_ID`, `host` ↔ optional `BALT_MIXPANEL_HOST`
      defaulting to `https://data.mixpanel.com`, every field description
      naming its variable), implement constructor-over-env resolution and
      `streams()`/unknown-stream rejection (design Decision 7) — verify
      with tests in `tests/test_mixpanel_connector.py`: settings construct
      from env, env used when constructor omits, constructor overrides
      env, missing config names the `BALT_...` variable, unknown stream
      lists the declared streams.
- [ ] 1.3 Write `README.md` documenting the Raw Event Export endpoint and
      day-range window mapping (inclusive `from_date`/`to_date`,
      `time_in_ms=true`, exact client-side `[start, end)` trim on event
      time, pre-2023 project time-zone caveat), service-account Basic
      auth and the required `project_id` parameter, every
      `BALT_MIXPANEL_*` variable in an `## Environment variables` table
      (including regional hosts), the `events` stream schema, an
      `## API reference` section linking
      `https://developer.mixpanel.com/reference/raw-event-export`, and a
      usage example with `ExtractWindow` — verify the usage snippet
      imports names that exist and names the env vars implemented in task
      1.2; seed `CHANGELOG.md` with the initial revision entry — verify
      its first entry describes the `events` stream.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and authenticated request
      construction (`GET <host>/api/2.0/export?from_date=<YYYY-MM-DD>&to_date=<YYYY-MM-DD>&time_in_ms=true&project_id=<id>`
      with `Authorization: Basic`) — verify with a test asserting the
      fake transport receives the expected URL, query parameters, and
      header, and that no `limit` parameter is ever sent.
- [ ] 2.2 Implement window → inclusive day-range translation from
      `ExtractWindow` only (UTC calendar dates of start/end, never wall
      clock) and the exact client-side half-open filter on event `time`
      (millisecond epoch → tz-aware UTC, then `start <= t < end`) (design
      Decision 3) — verify with tests: boundary events kept/dropped at
      both ends within a fetched day, sub-day window over a whole-day
      fetch, historical window independent of now.
- [ ] 2.3 Implement JSONL decoding — parse the body line by line as one
      JSON event per line, raising naming the malformed line before any
      batch exists (design Decision 5) — verify with tests: a multi-line
      response contributes every event, a malformed line raises with zero
      batches.
- [ ] 2.4 Implement projection (design Decision 6): required top-level
      fields (`event`, `time`, `distinct_id`, `insert_id`) raise naming
      stream/field when absent with zero batches, `$session_id` absent →
      NULL `session_id`, `properties` re-serialized as compact JSON with
      sorted keys, undeclared properties never widen the schema,
      `event_date` derived from `time` — verify with tests: drift cases
      (undeclared properties leave the stream unchanged; missing
      `distinct_id` raises with zero batches), `$session_id` absent →
      NULL, canonical `properties` rendering.
- [ ] 2.5 Implement the buffer → sort (`time`, `insert_id`, `event`,
      `distinct_id`) → `_BATCH_ROWS = 10_000` batch emission path (design
      Decisions 5 and 9) — verify with tests: deterministic order under
      shuffled input, batch schemas equal `spec.schema`.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for 401/403 with Mixpanel's error body,
      400 (bad date format), 429 (raised, never retried in place), 5xx,
      transport failures, and malformed JSON payloads (design Decision 8)
      — verify with tests: each failure mode raises the expected error
      type including status and response detail, and no batch is emitted
      from a failed response.

## 4. Contract acceptance tests

- [ ] 4.1 Cover the populated-window case through
      `assert_connector_contract(MixpanelConnector(...), window)` with a
      fake transport serving sanitized JSONL fixtures — verify the
      contract test passes.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema`.
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same
      window emit identical batches in identical order.
- [ ] 4.4 Cover schema drift — verify: an undeclared property added to an
      exported event leaves the stream unchanged, and a declared field
      missing from an event raises with zero batches emitted.
- [ ] 4.5 Register a `_mixpanel_contract_case` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching env
      credentials and the transport seam with a populated fake — verify
      the gate collects `MixpanelConnector` and its canonical-window
      contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes with no new findings.
- [ ] 5.2 `pyrefly check src tests` passes with no new findings.
- [ ] 5.3 `pytest -m "not integration"` passes, including
      `tests/test_connector_contract_gate.py` discovering the new
      connector.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/mixpanel/spec.md`.
