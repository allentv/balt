# Tasks

## 1. Scaffolding, configuration, and docs

- [ ] 1.1 Create `src/balt/connectors/google_analytics/` with the required
      layout — `__init__.py` (public re-exports only), `schemas.py`,
      `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the
      module-level frozen `StreamSpec` constants for `events`
      (`event_date`, `event_name`, `event_count`), `sessions`
      (`event_date`, `sessions`, `screen_page_views`), and `active_users`
      (`event_date`, `active_users`, `new_users`), each with
      `partition_by=("event_date",)` and default
      `write_mode="overwrite_partition"` (design Decisions 1 and 9) —
      verify all five files exist, `python -c "from
      balt.connectors.google_analytics import GoogleAnalyticsConnector"`
      succeeds, and `StreamSpec` construction rejects a non-date32
      `event_date`.
- [ ] 1.2 Map configuration to a `pydantic-settings` `BaseSettings` class
      (`GoogleAnalyticsSettings`: `access_token` ↔
      `BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN`, `property_id` ↔
      `BALT_GOOGLE_ANALYTICS_PROPERTY_ID`, every field description naming
      its variable), implement constructor-over-env resolution and
      `streams()`/unknown-stream rejection (design Decision 7) — verify
      with tests in `tests/test_google_analytics_connector.py`: settings
      construct from env, env used when constructor omits, constructor
      overrides env, missing config names the `BALT_...` variable, unknown
      stream lists the declared streams.
- [ ] 1.3 Write `README.md` documenting the `runReport` endpoint and
      window mapping (inclusive date range plus exact client-side
      `[start, end)` filter, property time-zone and sub-day caveats),
      OAuth token acquisition outside the connector, every
      `BALT_GOOGLE_ANALYTICS_*` variable in an `## Environment variables`
      table, the three stream schemas, an `## API reference` section
      linking
      `https://developers.google.com/analytics/devguides/reporting/data/v1/basics`
      and the `v1beta` `runReport` reference, and a usage example with
      `ExtractWindow` — verify the usage snippet imports names that exist
      and names the env vars implemented in task 1.2; seed `CHANGELOG.md`
      with the initial revision entry — verify its first entry describes
      the three metric streams.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and authenticated request
      construction (`POST https://analyticsdata.googleapis.com/v1beta/properties/<property_id>:runReport`,
      `Authorization: Bearer`, JSON body with `dateRanges`, `dimensions`,
      `metrics`, `limit`, `offset`) — verify with a test asserting the
      fake transport receives the expected URL, header, and body for each
      stream.
- [ ] 2.2 Implement window-to-`dateRanges` translation (inclusive
      `startDate`/`endDate` from `ExtractWindow` only, never wall clock),
      the exact client-side half-open filter on `event_date` (UTC
      midnight), spec-driven projection (requested dimensions/metrics
      mirror the declared schema, declared field missing raises naming
      stream/field with zero batches, envelope fields never projected),
      and `int()` conversion of string metric values to int64 (design
      Decisions 3, 4, 6) — verify with tests: boundary days kept/dropped
      at both ends, historical window independent of now, extra response
      fields absent from output, declared-missing-field raises with zero
      batches, string metrics converted.
- [ ] 2.3 Implement `limit`/`offset` pagination that keeps the body
      identical, advances `offset` by rows received, and stops at
      `rowCount` or an empty page (design Decision 5) — verify with tests:
      a multi-page `rowCount` emits every row exactly once, an empty
      report yields zero batches with the declared schema.
- [ ] 2.4 Implement the buffer → sort (`event_date`, `event_name` for
      `events`; `event_date` for the others) → `_BATCH_ROWS = 10_000`
      batch emission path (design Decision 9) — verify with tests:
      deterministic row order under shuffled input, batch schemas equal
      `spec.schema`.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for 401/403 with Google's
      `error.message`, other non-2xx responses (status, endpoint,
      message), invalid property/query rejections, transport failures, and
      bodies that are not the expected `runReport` JSON (design Decision
      8) — verify with tests: each failure mode raises the expected error
      type and message, and no batch is emitted from a failed response.

## 4. Contract acceptance tests

- [ ] 4.1 Cover the populated-window case through
      `assert_connector_contract(GoogleAnalyticsConnector(...), window)`
      with a fake transport serving sanitized fixtures — verify the
      contract test passes for all three streams.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema`.
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same
      window emit identical batches in identical order.
- [ ] 4.4 Cover schema drift — verify: an undeclared field added to a
      response row leaves the stream unchanged, and a declared field
      missing from a row raises with zero batches emitted.
- [ ] 4.5 Register a `_google_analytics_contract_case` factory in
      `_FACTORIES` of `tests/test_connector_contract_gate.py`,
      monkeypatching env credentials and the transport seam with a
      populated fake — verify the gate collects `GoogleAnalyticsConnector`
      and its canonical-window contract passes.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes with no new findings.
- [ ] 5.2 `pyrefly check src tests` passes with no new findings.
- [ ] 5.3 `pytest -m "not integration"` passes, including
      `tests/test_connector_contract_gate.py` discovering the new
      connector.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/google-analytics/spec.md`.
