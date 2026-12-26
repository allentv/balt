# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/segment/` with `__init__.py`
      re-exporting `SegmentConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite/slack connector layout — verify the package
      imports (`python -c "from balt.connectors.segment import
      SegmentConnector"`).
- [ ] 1.2 Declare `TRACKING_PLANS_SPEC` and
      `TRACKING_PLAN_RULES_SPEC` in `schemas.py` (module-level frozen
      `StreamSpec` constants, fixed `pa.Schema` with `tz="UTC"` on
      `created_at`/`updated_at`/`deprecated_at`, derived `event_date` in
      `partition_by`, `primary_key` on `id` for plans and no
      `primary_key` for rules per design.md Decision 7, `json_schema` as
      a canonical-JSON string column) — verify with tests that
      `SegmentConnector(plans=...)` returns `tracking_plans` plus one
      rules spec per binding, that no bindings yields only
      `tracking_plans`, and that a schema violating the UTC/partition
      rules is rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the request layer per design.md
      Decisions 3 and 8–9: `SegmentSettings` (`pydantic-settings`;
      `access_token` ↔ `BALT_SEGMENT_ACCESS_TOKEN`, field description
      naming the variable), constructor-first precedence,
      `Authorization: Bearer <token>` + `Accept: application/json`
      against the module-constant `https://api.segmentapis.com`, stdlib
      `urllib` behind the injectable `transport=` seam, and chained
      error translation (non-success → status + `errors[].message`;
      401/403 → token/scope/Protocols-prerequisite causes; 429 →
      response message with no in-process retry; connection failures →
      `ConnectionError` preserving the original; wrong-shape bodies →
      `ValueError` naming the endpoint) — verify with tests: env-only
      resolution, constructor overrides env, missing config names
      `BALT_SEGMENT_ACCESS_TOKEN`, header shapes, 401/429 wording with
      the `errors[]` message surfaced, unreachable host preserves the
      original failure.
- [ ] 2.2 Implement the `tracking_plans` extract per design.md
      Decisions 4–5: `GET /tracking-plans` with required
      `pagination.count = 1000` on every request (first included),
      `pagination.cursor` passed back verbatim from
      `data.pagination.next`, stop when `next` is absent or a page is
      empty, client-side exact `[start, end)` filter on `updatedAt`,
      projection onto declared columns only, final sort by `id` — verify
      with tests: count present on first and later pages, cursor
      propagation unchanged, boundary plans kept/dropped at both window
      edges, unparsable/missing `updatedAt` excludes the record,
      batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Implement the bound rules extract per design.md Decision 6:
      `plans={...}` binding with duplicate/unknown stream-name
      rejection, `GET /tracking-plans/{planId}/rules` per bound stream
      with the same count/cursor loop, `plan_id` column populated from
      the binding, client-side exact `[start, end)` filter on the rule's
      `updatedAt`, `json_schema` as canonical JSON, final sort by
      `(type, key, created_at)` — verify with tests: rules URL built
      from the binding, unknown extract stream lists declared names,
      boundary rules kept/dropped, canonical `json_schema` stability,
      zero matching rules yields zero batches with the declared schema.
- [ ] 2.4 Write `tests/test_segment_connector.py` with a canned
      transport covering the five required cases (populated window for
      both stream kinds via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 429 / malformed body, schema drift: an extra source field
      leaves the stream unchanged and a declared column missing from
      every record raises naming stream/column with zero batches) plus
      the request-construction, binding, and pagination cases from tasks
      2.2–2.3 — verify `pytest tests/test_segment_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `SegmentConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting
      `BALT_SEGMENT_ACCESS_TOKEN`, binding a fake plan id, and
      monkeypatching the transport seam with populated fakes for both
      stream kinds — verify the gate collects `SegmentConnector` and its
      canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/segment/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the
      `BALT_SEGMENT_ACCESS_TOKEN` variable, Public API token
      prerequisites, and the Protocols + Tracking Plan read-only scope
      requirements; the retrieval model — Tracking Plan pull, why raw
      events are not pulled; the `tracking_plans` stream and the
      `plans={...}` rules bindings with their window fields and declared
      columns; required `pagination.count`/opaque-cursor behavior; the
      200 req/min rules rate limit with no in-process retry; a usage
      snippet with `ExtractWindow`) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet imports
      names that exist and names the env var implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
