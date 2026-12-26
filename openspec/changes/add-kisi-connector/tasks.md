# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/kisi/` with `__init__.py`
      re-exporting `KisiConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.kisi import
      KisiConnector"`).
- [ ] 1.2 Declare `GROUPS_SPEC`, `USERS_SPEC`, `LOCKS_SPEC`, and
      `EVENTS_SPEC` in `schemas.py` (module-level frozen `StreamSpec`
      constants, fixed `pa.Schema` with `tz="UTC"` on every timestamp
      column, derived `event_date` in `partition_by` for all four
      streams) and seed `tests/test_kisi_connector.py` with the
      declaration test — verify `KisiConnector().streams()` returns
      exactly those four specs and that a schema violating the
      UTC/partition rules is rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution, request headers, and error
      translation: `KisiSettings` (`BALT_KISI_API_KEY`),
      constructor-first precedence, `ValueError` naming
      `BALT_KISI_API_KEY` when missing, `Authorization: KISI-LOGIN
      <key>` plus JSON `Accept`/`Content-Type` on every request,
      `KisiAPIError` carrying status/endpoint/body snippet with
      actionable 401/403 and 429 wording (naming the documented 5
      req/s and 1 req/s event-set limits), connection failures raised
      as chained `ConnectionError`s — verify with tests: env-only
      resolution, constructor overrides env, missing config names
      `BALT_KISI_API_KEY`, headers present on entity and event-set
      requests, 401/429 error wording, malformed JSON body raises,
      unreachable host preserves the original failure.
- [ ] 2.2 Implement the entity-stream paging pipeline for `groups`,
      `users`, and `locks` per design.md: fixed page sizes
      (250/100/250) with ascending `offset`, short-page termination,
      actionable error at the API's 20,000-offset ceiling instead of
      truncation, exact client-side `[start, end)` re-check on
      `created_at`, per-page declared-column presence check with
      zero-batch failure, projection onto declared columns only with
      strict ISO-8601 UTC parsing and null-window-time exclusion,
      final `(created_at, id)` sort, and 10,000-row batch slices —
      verify with tests: query-string construction (`limit`,
      `offset`), boundary records kept/dropped, ceiling error raised,
      batching at `_BATCH_ROWS=2`, and an extra source field leaving
      the stream unchanged.
- [ ] 2.3 Implement the `events` pipeline per design.md: `POST
      /event_sets` with `interval` built only from the window bounds,
      proactive midpoint split for windows wider than 90 days plus a
      reactive split on the API's interval rejection (max depth 32,
      actionable error naming the window), bounded status polling
      until `finished` with `failed` raising naming the event set,
      cursor pagination with `limit=50` until exhausted, exact
      client-side half-open check, and `(created_at, uuid)` sort —
      verify with tests: interval string derived from window bounds,
      a >90-day window split emits every event exactly once, failed
      status raises with zero batches, cursor exhaustion ends
      pagination, and the issued request methods are limited to GETs
      plus the event-set POST.
- [ ] 2.4 Complete `tests/test_kisi_connector.py` with the five
      required cases via `assert_connector_contract(connector,
      window)`: populated window across all four streams matching
      `spec.schema`, empty window yielding zero batches with
      `spec.schema`, idempotent rerun producing identical batches,
      error handling (missing config / 401 / 429 / malformed payload),
      and schema drift in both directions (extra source field leaves
      the stream unchanged; declared column missing raises naming
      stream/column with zero batches) — verify
      `pytest tests/test_kisi_connector.py` passes.

## 3. Contract gate

- [ ] 3.1 Register a `_kisi_contract_case` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting
      `BALT_KISI_API_KEY` and monkeypatching the transport seam with
      populated fakes for all four streams — verify the gate collects
      `KisiConnector` and its canonical-window contract passes.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/kisi/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the
      `BALT_KISI_API_KEY` variable and `KISI-LOGIN` header; required
      org admin/owner key rights; the `groups`/`users`/`locks`/
      `events` streams with their window fields and declared columns;
      offset scanning, 90-day event interval split and status
      polling, rate limits, read-only posture; usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial
      revision entry — verify the README's usage snippet imports names
      that exist and names the env var implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-kisi-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/kisi/spec.md` exists afterwards.
