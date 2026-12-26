# Tasks

## 1. Scaffolding, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/posthog/` with the required layout —
      `__init__.py` (public re-exports only), `schemas.py`,
      `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the
      module-level frozen `StreamSpec` constants for `events`
      (`event_date`, `timestamp`, `uuid`, `event`, `distinct_id`,
      `session_id` nullable, `properties`) and `active_users`
      (`event_date`, `active_users`), each with `partition_by=("event_date",)`
      and default `write_mode="overwrite_partition"` (design Decisions 1,
      8) — verify all five files exist, `python -c "from
      balt.connectors.posthog import PostHogConnector"` succeeds, and
      `StreamSpec` construction rejects a non-UTC `timestamp`.
- [ ] 1.2 Map configuration to a `pydantic-settings` `BaseSettings` class
      (`PostHogSettings`: `api_key` ↔ `BALT_POSTHOG_API_KEY`,
      `project_id` ↔ `BALT_POSTHOG_PROJECT_ID`, `host` ↔ optional
      `BALT_POSTHOG_HOST` defaulting to `https://us.i.posthog.com`, every
      field description naming its variable), implement constructor-over-
      env resolution and `streams()`/unknown-stream rejection (design
      Decision 6) — verify with tests in `tests/test_posthog_connector.py`:
      settings construct from env, env used when constructor omits,
      constructor overrides env, missing config names the `BALT_...`
      variable, unknown stream lists the declared streams.
- [ ] 1.3 Write `README.md` documenting the Query API endpoint and window
      mapping (HogQL literal UTC bounds plus exact client-side
      `[start, end)` filter, day-granularity `active_users`), keyset
      pagination and why `OFFSET` is never used, personal API key
      `query:read` scope, every `BALT_POSTHOG_*` variable in an
      `## Environment variables` table (including EU/self-hosted hosts),
      both stream schemas, an `## API reference` section linking
      `https://posthog.com/docs/api/queries` and
      `https://posthog.com/docs/sql`, and a usage example with
      `ExtractWindow` — verify the usage snippet imports names that exist
      and names the env vars implemented in task 1.2; seed `CHANGELOG.md`
      with the initial revision entry — verify its first entry describes
      both streams.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction
      (`POST <host>/api/environments/<project_id>/query/` with
      `Authorization: Bearer` and body `{"query": {"kind": "HogQLQuery",
      "name": ..., "query": ...}}`) — verify with a test asserting the
      fake transport receives the expected URL, header, and body kind.
- [ ] 2.2 Implement window → HogQL predicate translation for both streams
      (literal UTC bounds derived solely from `ExtractWindow`, never
      `now()` or relative intervals; `events` filters `timestamp >= start
      AND timestamp < end`, `active_users` filters the inclusive UTC days
      covering the window and groups by day) plus the exact client-side
      half-open re-filter on returned `timestamp` / on the day's UTC
      midnight (design Decision 3) — verify with tests: boundary events
      kept/dropped at both ends, `active_users` emits exactly the
      window's days, historical window independent of now, predicate
      contains no `now()`/`INTERVAL` token.
- [ ] 2.3 Implement keyset pagination for `events` — `ORDER BY timestamp
      ASC, uuid ASC LIMIT _PAGE_ROWS` (10_000), cursor predicate
      `timestamp >= <last>` repeating the window bounds, client-side
      dedupe of rows at the boundary timestamp by `uuid`, stop when a
      page returns fewer rows than requested, and an actionable error
      when a full page yields zero new rows (design Decision 4; no
      `OFFSET` anywhere) — verify with tests: a multi-page window emits
      every event exactly once, events sharing the boundary timestamp are
      not duplicated or dropped, the request body never contains `OFFSET`.
- [ ] 2.4 Implement spec-driven projection (declared positions keyed by
      the response `columns` list, `properties.$session_id AS session_id`
      with absent → NULL, `properties` re-serialized as compact JSON with
      sorted keys, declared column absent raises naming stream/field with
      zero batches, undeclared columns ignored) (design Decision 5) —
      verify with tests: drift cases (extra response columns leave the
      stream unchanged; declared column missing raises with zero batches),
      `session_id` absent → NULL, canonical `properties` rendering.
- [ ] 2.5 Implement the buffer → sort (`timestamp`, `uuid` for `events`;
      `event_date` for `active_users`) → `_BATCH_ROWS = 10_000` batch
      emission path (design Decision 8) — verify with tests: deterministic
      order under shuffled input, batch schemas equal `spec.schema`.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for 401/403 (bad key, missing
      `query:read`, wrong project), 400 (rejected query), 429 (raised,
      never retried in place), other 5xx and transport failures, a
      response without `results` (non-completed query status named in the
      error), and a body without the expected structure (design Decision
      7) — verify with tests: each failure mode raises the expected error
      type including status and response detail, and no batch is emitted
      from a failed response.

## 4. Contract acceptance tests

- [ ] 4.1 Cover the populated-window case through
      `assert_connector_contract(PostHogConnector(...), window)` with a
      fake transport serving sanitized fixtures — verify the contract
      test passes for both streams.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema`.
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same
      window emit identical batches in identical order.
- [ ] 4.4 Cover schema drift — verify: an undeclared column added to a
      response row leaves the stream unchanged, and a declared column
      missing from a row raises with zero batches emitted.
- [ ] 4.5 Register a `_posthog_contract_case` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching env
      credentials and the transport seam with a populated fake — verify
      the gate collects `PostHogConnector` and its canonical-window
      contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes with no new findings.
- [ ] 5.2 `pyrefly check src tests` passes with no new findings.
- [ ] 5.3 `pytest -m "not integration"` passes, including
      `tests/test_connector_contract_gate.py` discovering the new
      connector.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/posthog/spec.md`.
