# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/productboard/` with `__init__.py`
      re-exporting `ProductboardConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite/auth0/cursor connector layout — verify the
      package imports (`python -c "from balt.connectors.productboard import
      ProductboardConnector"`).
- [ ] 1.2 Declare `FEATURES_SPEC`, `ITEMS_SPEC`, and `NOTES_SPEC` in
      `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `created_at`/`updated_at`, derived
      `event_date` in `partition_by` for all three streams,
      `primary_key` on `id`, and a `fields` canonical-JSON string column
      carrying workspace-configured fields per design.md Decision 5) —
      verify with tests that `ProductboardConnector(...).streams()`
      returns exactly those three specs and that a schema violating the
      UTC/partition rules is rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the request layer per design.md
      Decisions 3 and 7–9: `ProductboardSettings` (`pydantic-settings`;
      `api_token` ↔ `BALT_PRODUCTBOARD_API_TOKEN`, field description
      naming the variable), constructor-first precedence,
      `Authorization: Bearer <token>` + `Accept: application/json`
      against the module-constant v2 base URL, stdlib `urllib` behind
      the injectable `transport=` seam, and chained error translation
      (non-2xx → error with status + API error context; 401/403 →
      token/scope cause; documented 400s surface the API message; 429 →
      no in-process retry; connection failures → `ConnectionError`
      preserving the original; wrong-shape bodies → `ValueError` naming
      the endpoint) — verify with tests: env-only resolution,
      constructor overrides env, missing config names
      `BALT_PRODUCTBOARD_API_TOKEN`, Bearer header shape, 401/429
      wording, unreachable host preserves the original failure.
- [ ] 2.2 Implement the `features` and `items` extracts per design.md
      Decisions 2 and 4: `GET /v2/entities` with
      `type[]=feature&type[]=subfeature` (features) or
      `type[]=product&type[]=component` (items), only documented query
      parameters sent (**no `limit`** — not in the OpenAPI),
      `pageCursor` taken verbatim from `links.next` until absent,
      client-side exact `[start, end)` filter on `updatedAt`, projection
      onto `id`/`type`/`created_at`/`updated_at` plus canonical-JSON
      `fields` (absent/null → NULL), final sort by `id` — verify with
      tests: type-scoped request construction per stream, boundary
      entities kept/dropped at both window edges, cursor termination on
      absent `links.next`, configured fields never widen the schema,
      batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Implement the `notes` extract per design.md Decision 4:
      `GET /v2/notes` with `createdFrom = window.start` and
      `createdTo = window.end` (ISO-8601, derived only from the window),
      `pageCursor` paging via `links.next`, exact client-side half-open
      re-check on `createdAt` (inclusive-end server copy dropped,
      inclusive-start copy kept), projection onto `id`/`type`/
      `created_at`/`updated_at` plus canonical-JSON `fields`, buffering
      newest-first pages and emitting ascending `(created_at, id)` —
      verify with tests: inclusive server bounds corrected client-side,
      multi-page window emits all notes in ascending order, unparsable
      or null `createdAt` excludes the record, `[redacted]` PII values
      pass through unchanged.
- [ ] 2.4 Write `tests/test_productboard_connector.py` with a canned
      transport covering the five required cases (populated window for
      all three streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 429 / malformed body, schema drift: an extra source field
      leaves the stream unchanged and a declared column missing from
      every record raises naming stream/column with zero batches) plus
      the request-construction and pagination cases from tasks 2.2–2.3
      — verify `pytest tests/test_productboard_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `ProductboardConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting
      `BALT_PRODUCTBOARD_API_TOKEN` and monkeypatching the transport
      seam with populated fakes for all three streams — verify the gate
      collects `ProductboardConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Expand `src/balt/connectors/productboard/README.md` (install
      note — no extra required, plain `pip install balt-etl`; the
      `BALT_PRODUCTBOARD_API_TOKEN` variable and personal-access-token
      prerequisite; the three streams with their window fields, the
      features/items type mapping, and declared columns; the
      canonical-JSON `fields` column; inclusive server bounds note; the
      `members:pii:read` redaction note; a usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial revision
      entry — verify the README's usage snippet imports names that exist
      and names the env var implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
