# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/auth0/` with `__init__.py`
      re-exporting `Auth0Connector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.auth0 import
      Auth0Connector"`).
- [ ] 1.2 Declare `USERS_SPEC` and `LOGS_SPEC` in
      `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `created_at`/`updated_at`/`date`,
      derived `event_date` in `partition_by` for both streams) and verify
      with tests that `Auth0Connector().streams()` returns exactly those
      two specs and that a schema violating the UTC/partition rules is
      rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the token exchange:
      `Auth0Settings` (`BALT_AUTH0_DOMAIN`, `BALT_AUTH0_CLIENT_ID`,
      `BALT_AUTH0_CLIENT_SECRET`), constructor-first precedence,
      domain normalization (strip scheme/trailing slash), form-encoded
      `POST https://<domain>/oauth/token` client-credentials request with
      `audience=https://<domain>/api/v2/`, `access_token` validation,
      bearer headers on data requests, and chained error translation
      (connection failures → `ConnectionError`, 401/403 → actionable
      authentication error, malformed token/JSON → `ValueError`) —
      verify with tests: env-only resolution, constructor overrides env,
      missing config names `BALT_AUTH0_DOMAIN`/`BALT_AUTH0_CLIENT_ID`/
      `BALT_AUTH0_CLIENT_SECRET`, token request carries the right URL,
      `grant_type`, and `audience`, token response without
      `access_token` raises, unreachable host preserves the original
      failure.
- [ ] 2.2 Implement the shared windowed paging pipeline per design.md:
      `q` Lucene range pre-filter with ISO-8601 UTC window bounds,
      `sort=<time>:1` offset pagination with `per_page=100` and
      `search_engine=v3` for `users`, short-page termination, the
      proactive 1,000-result cap check plus reactive users-400 message
      match driving midpoint window splitting (max depth 32, actionable
      error naming the window), exact client-side `[start, end)`
      re-check, per-page declared-column presence check with zero-batch
      failure, projection onto declared columns only, strict timestamp
      parsing with null-window-time exclusion, final `(time, id)` sort,
      and 10,000-row batch slices — verify with tests: query-string
      construction for both streams, boundary records kept/dropped,
      split at `_MAX_SPLIT_DEPTH` emits each record exactly once,
      batching at `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_auth0_connector.py` with a canned transport
      covering the five required cases (populated window for both
      streams via `assert_connector_contract`, empty window yielding
      zero batches with `spec.schema`, idempotent rerun producing
      identical batches, error handling for missing config / 401 / 429
      with rate-limit headers / malformed JSON body, schema drift: an
      extra source field leaves the stream unchanged and a declared
      column missing from every record raises naming stream/column with
      zero batches) plus pagination termination and token-request shape
      — verify `pytest tests/test_auth0_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register an `Auth0Connector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the three
      `BALT_AUTH0_*` variables and monkeypatching the transport seam
      with a populated fake for both streams — verify the gate collects
      `Auth0Connector` and its canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/auth0/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the three
      `BALT_AUTH0_*` variables; required scopes `read:users` and
      `read:logs`; the `users`/`logs` streams with their window fields
      and declared columns; pagination/cap/split behavior; usage
      snippet with `ExtractWindow`) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet imports
      names that exist and names the env vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-auth0-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/auth0/spec.md` exists afterwards.
