# Tasks

## 1. Scaffold and stream declarations

- [ ] 1.1 Create the folder `src/balt/connectors/confluence/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` declarations for `pages`, `blogposts` (row `content_id`/`title`/`content_type`/`status`/`space_key`/`space_name`/`page_url`/`last_modified`, derived `event_date`) and `spaces` (`space_id`/`space_key`/`name`/`space_type`/`status`/`created_at`, derived `event_date`) — all timestamps tz="UTC", `partition_by=("event_date",)`, default `overwrite_partition`, non-empty `primary_key` — and `connector.py` holds `ConfluenceConnector` plus its stream-binding dataclass with a module docstring documenting the endpoints, CQL mapping, auth, and env vars; `__init__.py` re-exports `ConfluenceConnector`, `ConfluenceSettings`, the stream dataclass, and the three specs — verify all five files exist, `python -c "from balt.connectors.confluence import ConfluenceConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [ ] 1.2 Implement config resolution (constructor `base_url`/`email`/`api_token` override `BALT_CONFLUENCE_BASE_URL`/`BALT_CONFLUENCE_EMAIL`/`BALT_CONFLUENCE_API_TOKEN`, missing value raises naming the variable) and `streams()`/unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [ ] 1.3 Write `README.md` documenting the endpoints and window mapping (`lastmodified` for `pages`/`blogposts`, `createdAt` for `spaces`, half-open UTC, CQL superset pre-filter), authentication and every `BALT_CONFLUENCE_*` environment variable, the three stream schemas, and a usage example — verify: the README names each environment variable handled in task 1.2, shows `extract()` called with an `ExtractWindow`, and carries an environment-variable table plus API-reference links to `GET /wiki/rest/api/search` and `GET /wiki/api/v2/spaces` (confirm the doc URLs resolve)
- [ ] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoints, streams, and layout introduced by this change) — verify: the changelog exists and its first entry lists `spaces`, `pages`, and `blogposts`

## 2. Windowed extraction — content streams

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor argument) and authenticated request construction (Basic `base64(email:api_token)`, `Accept: application/json`, endpoint `{base_url}/wiki/rest/api/search`) — verify with a test asserting the fake transport receives the expected URL, `Authorization` header, and `cql` parameter
- [ ] 2.2 Implement window-to-CQL translation built solely from `ExtractWindow` (`type = <page|blogpost> AND lastmodified >= "<start-24h>" AND lastmodified < "<end+24h>" ORDER BY lastmodified asc`, minute-precision literals, ±24 h superset margin, URL-encoded, `limit=100`), the authoritative client-side exact `[start, end)` re-filter on parsed `lastModified`, spec-driven parsing (missing declared field raises naming stream/column before any batch, undeclared fields dropped), two-phase validate-then-emit, and 10,000-row batching — verify with tests: half-open filtering at both boundaries, sub-second window bounds exact despite minute-precision CQL, historical window independent of now, CQL bounds carry the ±24 h margin derived only from the window, declared-missing-field raises with zero batches, extra response fields absent from output
- [ ] 2.3 Implement `_links.next` cursor pagination (follow the body link until absent, resolve relative links against `{base_url}/wiki`, no constructed offsets) and the client-side total order `(last_modified, content_id)` applied before emission — verify with tests: a multi-page fake response emits every page's rows exactly once in declared order with schema equal to `spec.schema`, and rows arriving tied on `lastmodified` are tie-broken by content id

## 3. Windowed extraction — spaces stream

- [ ] 3.1 Implement the `spaces` stream against `GET /wiki/api/v2/spaces?limit=250` (documented maximum): follow body `_links.next` cursor pagination until absent, parse `createdAt` (ISO 8601 with milliseconds → UTC), apply the authoritative half-open `[start, end)` filter (the endpoint exposes no server-side date predicate), and emit in the total order `(created_at, space_id)` — verify with tests: half-open filtering at both boundaries, a listing spanning multiple pages emits all in-window spaces once, zero in-window spaces yield a valid zero-row stream

## 4. Error handling

- [ ] 4.1 Raise actionable errors: 401/403 → `PermissionError` naming the status, endpoint, `BALT_CONFLUENCE_EMAIL`, and `BALT_CONFLUENCE_API_TOKEN`; other non-2xx → error with status, endpoint, and a body snippet; `URLError` → `ConnectionError` chained to the original; malformed JSON or a 200 body without a `results` list → `ValueError` — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 5. Contract acceptance tests

- [ ] 5.1 Add `tests/test_confluence_connector.py` with sanitized inline JSON fixtures and a fake transport routing on request URL covering the populated-window case via `assert_connector_contract(ConfluenceConnector(...), window)` across all three streams — verify: the contract test passes and returns the expected row counts per stream
- [ ] 5.2 Cover the empty-window case — verify: zero-row extract completes for every stream with schema equal to `spec.schema`
- [ ] 5.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order for every stream
- [ ] 5.4 Cover schema drift: an undeclared field added to the payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass
- [ ] 5.5 Verify the settings class loads directly from the environment (`ConfluenceSettings()` with no connector, every field description naming its `BALT_CONFLUENCE_*` variable) — verify: the test passes and all task 1.2 config-precedence tests still pass unchanged
- [ ] 5.6 Register `tests/contract_cases/confluence.py` in `tests/contract_cases/confluence.py` in `tests/test_connector_contract_gate.py` (sets `BALT_CONFLUENCE_*` env values and a fake transport serving one spec-exact row per stream) — verify: `ConfluenceConnector` is discovered and passes `test_connector_passes_contract_gate`

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes with no new findings
- [ ] 6.2 `pyrefly check src tests` passes with no new findings
- [ ] 6.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector
