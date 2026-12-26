# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/pardot/` with `__init__.py`
      re-exporting `PardotConnector` and the `StreamSpec` factory, plus
      `README.md`/`CHANGELOG.md` matching the salesforce connector layout
      (per design.md Decision 8) — `schemas.py` holds the module-level
      fixed `PARDOT_RECORD_SCHEMA` (`id` int64, `created_at`,
      `updated_at` tz="UTC", derived `event_date` date32) and
      `records_stream_spec(name)` with
      `partition_by=("event_date",)` / default `overwrite_partition`, and
      `connector.py` holds `PardotConnector` with a module docstring
      documenting the endpoint, auth, and env vars — verify all five files
      exist, `python -c "from balt.connectors.pardot import PardotConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps
      or an empty primary key.
- [ ] 1.2 Implement config resolution and stream binding per design.md
      Decisions 2 and 7: `PardotSettings` (`pydantic-settings`;
      `BALT_PARDOT_ACCESS_TOKEN`, `BALT_PARDOT_BUSINESS_UNIT_ID`, field
      descriptions naming each variable), constructor
      `access_token`/`business_unit_id` overrides, the
      `objects={"<stream>": "<collection>"}` binding with one `StreamSpec`
      per entry, the `date_field` allowlist (`updatedAt` default,
      `createdAt`), collection-name identifier validation, and
      unknown-stream lookup — verify with tests: env used when the
      constructor omits, constructor overrides env, missing config names
      the `BALT_...` variable, an invalid collection name or non-allowlisted
      date field raises before any request, and an unknown stream lists the
      bound names.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md Decisions 3 and 6: `GET
      https://pi.pardot.com/api/v5/objects/<collection>` with
      `fields=<declared columns>`, `<date_field>AfterOrEqualTo=<floor(start)>`,
      `<date_field>Before=<ceil(end)>` as `YYYY-MM-DDTHH:MM:SS+00:00`
      with `+` URL-encoded, `orderBy=<date_field> ASC`, `limit=1000`,
      `Authorization: Bearer` plus `Pardot-Business-Unit-Id` headers —
      verify with a test asserting the fake transport receives the
      expected URL, encoded window literals (floored start, ceiled end),
      sort/limit parameters, and both headers.
- [ ] 2.2 Implement page-token pagination per design.md Decision 4:
      follow `nextPageToken` with **only** `fields` and the token
      (asserting no filter/limit/sort accompanies it), end when no token
      returns, and raise an actionable error naming the 100,000-record
      sequence cap when a full-size (`limit`) page arrives tokenless —
      verify with tests: a multi-page window emits every record, the
      token request shape is token+fields only, and the cap error raises
      with zero batches.
- [ ] 2.3 Implement boundary filtering, ordering, and spec-driven
      projection per design.md Decisions 5–6: convert offset timestamps to
      UTC, re-check exact `[start, end)` (keep `== start`, drop `== end`),
      derive `event_date` from the configured date field, raise naming
      stream/field when a declared field is absent from a successful
      response (zero batches), drop undeclared response fields, sort by
      `(date field, id)` ascending, emit batches of `_BATCH_ROWS = 10_000`
      — verify with tests: boundary records kept/dropped, a
      `createdAt`/`updatedAt` value with a non-UTC offset round-trips to
      the exact UTC timestamp and `event_date`, declared-missing-field
      raises with zero batches, drift (extra response field leaves the
      stream unchanged), tied timestamps are ordered by `id`, and batching
      at `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_pardot_connector.py` with sanitized inline
      JSON fixtures and a fake transport covering the five mandated cases
      (populated window via
      `assert_connector_contract(PardotConnector(...), window)`, empty
      window, idempotent rerun, error handling for rejected credentials /
      expired page token / malformed payload, schema drift) plus the
      request-shape, pagination, cap, validation, and ordering assertions
      from tasks 2.1–2.3 — verify `pytest tests/test_pardot_connector.py`
      passes.

## 3. Contract gate

- [ ] 3.1 Register a `PardotConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, injecting the fake
      transport with a populated fixture — verify the gate collects
      `PardotConnector` and its canonical-window contract passes.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/pardot/README.md` (install note —
      no extra required, `BALT_PARDOT_ACCESS_TOKEN` /
      `BALT_PARDOT_BUSINESS_UNIT_ID` environment variables with
      constructor overrides, the external Salesforce OAuth note, the
      stream-to-collection binding and stream schema, `date_field`
      allowlist, the token pagination and 100k sequence cap, usage snippet
      with `ExtractWindow`, and an `## API reference` section linking the
      Version 5 overview, Prospects, Opportunities, Getting Started, and
      Error Codes pages) and seed `CHANGELOG.md` with the initial revision
      entry — verify the README's usage snippet imports names that exist
      and names the env vars implemented in task 1.2.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/pardot/spec.md`.
