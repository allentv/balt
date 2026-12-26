# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/okta/` with `__init__.py`
      re-exporting `OktaConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.okta import
      OktaConnector"`).
- [ ] 1.2 Declare `USERS_SPEC` and `LOGS_SPEC` in `schemas.py`
      (module-level frozen `StreamSpec` constants, fixed `pa.Schema`
      with `tz="UTC"` on `created`/`published` and every other
      timestamp column, derived `event_date` in `partition_by`, primary
      keys `id`/`uuid`) and verify with tests that
      `OktaConnector().streams()` returns exactly those two specs and
      that a schema violating the UTC/partition rules is rejected at
      construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and request authentication:
      `OktaSettings` (`BALT_OKTA_ORG_URL`, `BALT_OKTA_API_TOKEN`),
      constructor-first precedence, org-URL normalization (scheme and
      trailing slash tolerated; base always `https://<host>/api/v1`),
      `Authorization: SSWS <token>` header on every data request, and
      chained error translation (connection failures →
      `ConnectionError`, 401/403 → actionable error naming the endpoint
      and the `okta.users.read`/`okta.logs.read` scopes, non-JSON or
      non-array body → `ValueError` before any batch) — verify with
      tests: env-only resolution, constructor overrides env, missing
      config names `BALT_OKTA_ORG_URL`/`BALT_OKTA_API_TOKEN`, the
      SSWS header is sent on both streams' requests, unauthorized
      response raises naming the scopes, unreachable host preserves the
      original failure.
- [ ] 2.2 Implement the shared windowed paging pipeline per design.md:
      users `search` pre-filter `created ge "<start−1s>" and created
      lt "<end+1s>"` at ISO-8601 millisecond precision, URL-encoded;
      logs bounded query `since`/`until` with the same one-second
      widening, `sortOrder=ASCENDING`, `limit=1000` (users
      `limit=200`); `Link: rel="next"` cursor following with
      verbatim link use and termination on an absent next link; exact
      client-side `[start, end)` re-check with null-window-time
      exclusion; per-page declared-column presence check with zero-batch
      failure; projection onto declared columns only with flattened
      nested paths (`profile.login`, `outcome.result`,
      `client.ipAddress`); strict tz-aware UTC timestamp parsing; final
      `(time, id)` sort; 10,000-row batch slices — verify with tests:
      query-string construction for both streams (widened bounds,
      `sortOrder`, `limit`), boundary records kept/dropped,
      next-link followed across pages then no-link termination, and
      batching at `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_okta_connector.py` with a canned transport
      covering the five required cases (populated window for both
      streams via `assert_connector_contract`, empty window yielding
      zero batches with `spec.schema`, idempotent rerun producing
      identical batches, error handling for missing config / 401 /
      429 with `X-Rate-Limit-*` headers / malformed JSON body, schema
      drift: an extra source field leaves the stream unchanged and a
      declared column missing from every record raises naming
      stream/column with zero batches) plus pagination termination and
      the SSWS header shape — verify `pytest
      tests/test_okta_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register an `OktaConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the two
      `BALT_OKTA_*` variables and monkeypatching the transport seam
      with a populated fake for both streams — verify the gate collects
      `OktaConnector` and its canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/okta/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the two
      `BALT_OKTA_*` variables; required scopes `okta.users.read` and
      `okta.logs.read`; the `users`/`logs` streams with their window
      fields and declared columns; cursor-pagination behavior; usage
      snippet with `ExtractWindow`) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet
      imports names that exist and names the env vars implemented in
      task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
