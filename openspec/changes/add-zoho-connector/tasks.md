# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/zoho/` with `__init__.py`
      re-exporting `ZohoConnector` and the `StreamSpec` factory, plus
      `README.md`/`CHANGELOG.md` matching the salesforce connector layout
      (per design.md Decision 8) — `schemas.py` holds the module-level
      fixed `ZOHO_RECORD_SCHEMA` (`id` string, `created_time`,
      `modified_time` tz="UTC", derived `event_date` date32) and
      `records_stream_spec(name)` with `partition_by=("event_date",)` /
      default `overwrite_partition`, and `connector.py` holds
      `ZohoConnector` with a module docstring documenting the endpoint,
      the multi-DC domain, auth, and env vars — verify all five files
      exist, `python -c "from balt.connectors.zoho import ZohoConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps
      or an empty primary key.
- [ ] 1.2 Implement config resolution and stream binding per design.md
      Decisions 2 and 7: `ZohoSettings` (`pydantic-settings`;
      `BALT_ZOHO_API_DOMAIN` default `https://www.zohoapis.com`,
      `BALT_ZOHO_ACCESS_TOKEN`, field descriptions naming each variable),
      constructor `api_domain`/`access_token` overrides, the
      `modules={"<stream>": "<module API name>"}` binding with one
      `StreamSpec` per entry, the `date_field` allowlist
      (`Modified_Time` default, `Created_Time`), module-name identifier
      validation, and unknown-stream lookup — verify with tests: env used
      when the constructor omits, constructor overrides env, default
      domain used when neither is set, missing config names the `BALT_`
      variable, an invalid module name or non-allowlisted date field
      raises before any request, and an unknown stream lists the bound
      names.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md Decision 3: `GET {api-domain}/crm/v8/{module}/search`
      with the percent-encoded criteria
      `((<date_field>:greater_equal:<floor(start>) )and( <date_field>:less_than:<ceil(end)>))`
      as UTC `+00:00` literals, `per_page=200`, `page`,
      `sort_by=<date_field> asc`, `approved=both`, `converted=both`, and
      the `Authorization: Zoho-oauthtoken` header — verify with a test
      asserting the fake transport receives the expected URL, encoded
      window literals (floored start, ceiled end, encoded `:`/`+`),
      pagination/sort/state parameters, and auth header.
- [ ] 2.2 Implement page pagination, the 204 empty response, and the
      2,000-record cap bisection per design.md Decision 4: follow
      `page=1,2,...` until a short page or a 204 no-content response ends
      the search; on `400 LIMIT_REACHED` bisect the sub-window at its
      whole-second midpoint and search each half recursively, raise an
      actionable error when a `≤1s` sub-window is still capped, and
      dedupe collected rows by `id` — verify with tests: a multi-page
      window emits every record, a 204 yields an empty result (no error),
      a forced over-cap window splits until complete with every record
      exactly once, an unsplittable capped window raises with zero
      batches, and duplicate ids across sub-windows collapse to one row.
- [ ] 2.3 Implement boundary filtering, ordering, and spec-driven
      projection per design.md Decisions 5–6: convert offset timestamps to
      UTC, re-check exact `[start, end)` (keep `== start`, drop `== end`),
      derive `event_date` from the configured date field, raise naming
      stream/field when a declared field is absent from a successful
      response (zero batches), drop undeclared response fields, sort by
      `(date field, id)` ascending, emit batches of `_BATCH_ROWS = 10_000`
      with normalized string ids — verify with tests: boundary records
      kept/dropped, a `Modified_Time` with a non-UTC offset round-trips to
      the exact UTC timestamp and `event_date`, declared-missing-field
      raises with zero batches, drift (extra response field leaves the
      stream unchanged), tied timestamps ordered by `id`, and batching at
      `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_zoho_connector.py` with sanitized inline JSON
      fixtures and a fake transport covering the five mandated cases
      (populated window via
      `assert_connector_contract(ZohoConnector(...), window)`, empty
      window, idempotent rerun, error handling for rejected credentials /
      malformed payload, schema drift) plus the request-shape, pagination,
      bisection, config, and ordering assertions from tasks 2.1–2.3 —
      verify `pytest tests/test_zoho_connector.py` passes.

## 3. Contract gate

- [ ] 3.1 Register a `ZohoConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, injecting the fake
      transport with a populated fixture — verify the gate collects
      `ZohoConnector` and its canonical-window contract passes.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/zoho/README.md` (install note — no
      extra required, `BALT_ZOHO_API_DOMAIN` /
      `BALT_ZOHO_ACCESS_TOKEN` environment variables with constructor
      overrides, the multi-DC table and the token exchange's `api_domain`
      discovery note, the external-OAuth note, the
      stream-to-module binding and stream schema, `date_field` allowlist,
      the criteria encoding and 2,000-record cap bisection, usage snippet
      with `ExtractWindow`, and an `## API reference` section linking the
      Search Records, Get Records, Multi DC, Access & Refresh Tokens, and
      Status Codes pages) and seed `CHANGELOG.md` with the initial
      revision entry — verify the README's usage snippet imports names
      that exist and names the env vars implemented in task 1.2.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/zoho/spec.md`.
