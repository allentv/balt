# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/commercetools/` with `__init__.py`
      re-exporting `CommercetoolsConnector`, plus `README.md`/
      `CHANGELOG.md` matching the auth0/buildkite connector layout —
      verify the package imports
      (`python -c "from balt.connectors.commercetools import CommercetoolsConnector"`).
- [ ] 1.2 Declare `PRODUCTS_SPEC`, `ORDERS_SPEC`, and `CUSTOMERS_SPEC`
      in `schemas.py` (module-level frozen `StreamSpec` constants; fixed
      `pa.Schema` with `tz="UTC"` on `created_at`/`last_modified_at`,
      `primary_key=("id",)`, `partition_by=("event_date",)` with the
      derived `event_date` column, columns exactly as listed in
      design.md Decision 10) and verify with tests that
      `CommercetoolsConnector().streams()` returns exactly those three
      specs and that a schema violating the UTC/partition rules is
      rejected at construction by `StreamSpec`.

## 2. Configuration and authentication

- [ ] 2.1 Implement config resolution: `CommercetoolsSettings`
      (`BALT_COMMERCETOOLS_PROJECT_KEY`, `BALT_COMMERCETOOLS_REGION`,
      `BALT_COMMERCETOOLS_CLIENT_ID`, `BALT_COMMERCETOOLS_CLIENT_SECRET`,
      optional `BALT_COMMERCETOOLS_SCOPE`), constructor-first
      precedence, derived hosts
      (`https://api.{region}.commercetools.com/{projectKey}` data base,
      `https://auth.{region}.commercetools.com/oauth/token`), and
      settings errors naming the `BALT_COMMERCETOOLS_*` variable —
      verify with tests: env-only resolution, constructor overrides
      env, missing config names each required variable, derived URLs
      match the documented host pattern.
- [ ] 2.2 Implement the client-credentials token exchange (form-encoded
      POST with `Authorization: Basic base64(client_id:client_secret)`,
      `grant_type=client_credentials`, scope defaulting to
      `manage_project:<projectKey>` or the `BALT_COMMERCETOOLS_SCOPE`
      value, `access_token` validation naming the token endpoint, one
      token per `extract()` call, `Authorization: Bearer` on data
      requests) and chained error translation (non-2xx token response
      raises naming the auth endpoint with status and body message;
      connection failures raise chained `ConnectionError`; 401/403 on
      data requests raise an authentication error naming the endpoint
      and the `view_products`/`view_orders`/`view_customers` scopes) —
      verify with tests: token request carries Basic auth, grant type,
      and default/overridden scope; token response without
      `access_token` raises; unreachable host preserves the original
      failure.

## 3. Windowed extraction

- [ ] 3.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and the windowed paging
      pipeline per design.md Decisions 6–8: the `where` pre-filter
      `createdAt > "<start − 1 ms>" and createdAt < "<ceil(end) ms>"`
      with millisecond `Z` bounds derived solely from the window,
      `sort=createdAt asc` + `sort=id asc`, `limit=500`,
      `withTotal=false`, offset advancement with short-page
      termination, the proactive offset-10000 check driving midpoint
      window splitting (max depth 32, actionable error naming the
      window), exact client-side `[start, end)` re-check on parsed
      `created_at`, and final `(createdAt, id)` ordering — verify with
      tests: query-string construction, boundary records kept/dropped,
      split at `_MAX_SPLIT_DEPTH` raises rather than truncating, a
      split window still emits each record exactly once.
- [ ] 3.2 Implement spec-driven projection and batching: per-page
      declared-column presence check on JSON paths (page-wide absence
      raises naming stream/column before any batch; record-level
      absence emits NULL), undeclared fields dropped, strict ISO-8601
      UTC timestamp parsing, `event_date` derived from `created_at`,
      whole-window materialization before the first yield, and
      10,000-row batch slices — verify with tests: drift error with
      zero batches, extra source field leaves the stream schema
      unchanged, null window time excludes the record, batching flushes
      at `_BATCH_ROWS=2`.

## 4. Contract acceptance tests

- [ ] 4.1 Write `tests/test_commercetools_connector.py` with sanitized
      inline JSON fixtures and a fake transport covering the five
      required cases: populated window for all three streams via
      `assert_connector_contract(CommercetoolsConnector(...), window)`;
      empty window yielding zero batches with `spec.schema`;
      idempotent rerun producing identical batches; error handling
      (missing config naming the env var, 401, 429 with no retry,
      malformed JSON body); schema drift (extra source field leaves the
      stream unchanged; declared column missing from every record
      raises naming stream/column with zero batches) — verify
      `pytest tests/test_commercetools_connector.py` passes.

## 5. Contract gate and docs

- [ ] 5.1 Register a `CommercetoolsConnector` factory in `_FACTORIES`
      of `tests/test_connector_contract_gate.py`, setting the four
      required `BALT_COMMERCETOOLS_*` variables and monkeypatching the
      transport seam with a populated fake for all three streams —
      verify the gate collects `CommercetoolsConnector` and its
      canonical-window contract passes.
- [ ] 5.2 Expand `src/balt/connectors/commercetools/README.md`
      (install note — no extra required, plain `pip install balt-etl`;
      every `BALT_COMMERCETOOLS_*` variable and the derived host
      pattern; required scopes and the least-privilege `view_*`
      alternatives; the `products`/`orders`/`customers` streams with
      their window fields and declared columns; predicate/pagination/
      split behavior; a usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the
      README's usage snippet imports names that exist and names every
      env var implemented in tasks 2.1–2.2.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes with no new findings.
- [ ] 6.2 `pyrefly check src tests` passes with no new findings.
- [ ] 6.3 `pytest -m "not integration"` passes, including
      `tests/test_connector_contract_gate.py` discovering the new
      connector.

## Workflow follow-up

- Archive the change after review (`openspec archive
  add-commercetools-connector`) and confirm the delta landed in
  `openspec/specs/connectors/commercetools/spec.md`.
