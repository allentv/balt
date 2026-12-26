# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create the folder `src/balt/connectors/webflow/` with the required
      layout — `__init__.py` (public re-exports only: `WebflowConnector` and
      the declared `StreamSpec`s), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed
      `pa.Schema`/`StreamSpec` constants for `sites`, `collections`, and
      `items` (every timestamp tz="UTC", derived `event_date`,
      `partition_by=("event_date",)`, default `overwrite_partition`; items
      carry `collection_id`, promoted `name`/`slug`, and the compact-JSON
      `field_data` column) — verify all five files exist,
      `python -c "from balt.connectors.webflow import WebflowConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps.
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`WebflowSettings`, `env_prefix="BALT_WEBFLOW_"`:
      `access_token` ↔ `BALT_WEBFLOW_ACCESS_TOKEN`, `site_id` ↔
      `BALT_WEBFLOW_SITE_ID`, every field description naming its variable)
      and implement config resolution (constructor arguments override the
      settings, missing value raises naming the `BALT_...` variable),
      `streams()`, and unknown-stream lookup — verify with tests: settings
      construct directly from env, env used when constructor omits,
      constructor overrides env, missing config names the variable, unknown
      stream lists declared names.
- [ ] 1.3 Write `README.md` documenting the three endpoints and the window
      mapping (exact client-side `[start, end)` filter on `last_updated`,
      sub-day semantics), API versioning (v2 pinned by the `/v2/` URI
      namespace and `Accept: application/json`; the v1
      `accept-version`/`api_version` headers are retired and never sent —
      link developers.webflow.com/data/reference/versioning and the
      2022-06-21 changelog entry), authentication
      (`Authorization: Bearer`, required `sites:read`/`cms:read` scopes)
      and every `BALT_WEBFLOW_*` variable in an `## Environment variables`
      table (variable, purpose, required, constructor override), the three
      stream schemas, an `## API reference` section linking
      `https://developers.webflow.com/data/reference/sites/list`,
      `.../cms/collection-items/staged-items/list-items`, and
      `https://developers.webflow.com/home/changelog/2022/6/21` (verify the
      exact docs URLs resolve), and a usage example showing `extract()`
      called with an `ExtractWindow` — verify the table names each
      environment variable implemented in task 1.2.
- [ ] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry
      (endpoints, streams, and layout introduced by this change) — verify
      the changelog's first entry describes the `sites`, `collections`, and
      `items` streams.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and request construction per design.md
      Decision 2: every request on a `/v2/` path against
      `https://api.webflow.com` with `Authorization: Bearer`,
      `Accept: application/json`, and no `accept-version`/`api_version`/
      `X-Webflow-Version` header — verify with a test asserting the headers
      and path namespace the fake transport receives.
- [ ] 2.2 Implement `sites` and `collections`: single-response fetches
      (`GET /v2/sites`, `GET /v2/sites/{site_id}/collections`), exact
      client-side `[start, end)` filter on parsed `last_updated`, spec-driven
      projection (mandatory fields raise naming stream and field when
      missing; nullable `last_published` absent → NULL; `fields` absent →
      `[]`; undeclared keys dropped), rows sorted ascending by `id` —
      verify with tests: boundary rows kept/dropped, historical window
      independent of current time, declared-missing field raises with zero
      batches, added response fields leave the stream unchanged.
- [ ] 2.3 Implement `items` per design.md Decisions 4–5: enumerate the
      configured site's collections, page each with `offset`/`limit=100`
      advancing until `offset >= pagination.total` (failure on a later page
      raises with zero batches), stamp `collection_id` on every row,
      promote `fieldData.name`/`slug`, render the remaining content fields
      as compact JSON (`sort_keys=True`, fixed separators) in
      `field_data` with missing/non-object `fieldData` raising before any
      batch, filter client-side on `last_updated`, sort by
      (`collection_id`, `id`), batch at `_BATCH_ROWS = 10_000` — verify
      with tests: multi-page collection emits every in-window item once,
      items from differently-shaped collections share the declared schema,
      `field_data` is byte-identical across reruns, batching at
      `_BATCH_ROWS = 2`.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for HTTP-level failures (status,
      endpoint, body snippet — including 401/403 and rate-limit 429) and
      malformed JSON — verify with tests: each failure mode raises the
      expected error type and message, and no batch is emitted from a
      failed page.

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_webflow_connector.py` with sanitized inline JSON
      fixtures and a fake transport covering the populated-window case via
      `assert_connector_contract(WebflowConnector(...), window)` — verify
      the contract test passes for all three streams.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema` for each stream.
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order.
- [ ] 4.4 Cover schema drift: an undeclared field added to a response row
      leaves the stream unchanged, and a declared field missing from a row
      raises with zero batches emitted — verify both drift tests pass.

## 5. Contract gate

- [ ] 5.1 Register a `WebflowConnector` factory (`_webflow_contract_case`)
      in `_FACTORIES` of `tests/test_connector_contract_gate.py`,
      monkeypatching the transport seam with populated fakes for all three
      streams — verify the gate collects `WebflowConnector` and its
      canonical-window contract passes.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
