# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/appsflyer/` with the
      required layout — `__init__.py` (public re-exports of
      `AppsflyerConnector` and the declared `StreamSpec`s),
      `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`:
      `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec`
      constants for `aggregates` and `installs` (date32 `date`,
      tz="UTC" timestamps, derived `event_date` date32,
      `partition_by=("event_date",)`, default `overwrite_partition`) and
      `connector.py` holds `AppsflyerConnector` with a module docstring
      documenting both Pull API endpoints, Bearer auth, and env vars —
      verify all five files exist,
      `python -c "from balt.connectors.appsflyer import AppsflyerConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC
      timestamps
- [x] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`AppsflyerSettings`: `app_id` ↔
      `BALT_APPSFYER_APP_ID`, `api_token` ↔ `BALT_APPSFYER_API_TOKEN`,
      every field carrying a description naming its variable) and
      implement config resolution, constructor-overrides-environment
      precedence, missing-value errors naming the `BALT_...` variable,
      `streams()`, and unknown-stream lookup — verify with tests: settings
      construct directly from env, env used when constructor omits,
      constructor overrides env, missing config names the variable,
      unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting both endpoints and their window
      mappings (aggregates: inclusive `from`/`to` attribution dates
      covering the window's days + exact client-side `[start, end)` on
      `Date`; installs: timestamped `from` inclusive/`to` exclusive equal
      to the window + client-side `Install Time` re-check; `timezone=UTC`
      always explicit), the integrity gate (AppsFlyer publishes no
      checksum; non-CSV bodies, ragged rows, missing declared columns,
      and `maximum_rows` cap hits are hard errors), report-generation
      quotas, LTV restatement guidance, Bearer auth and both
      `BALT_APPSFYER_*` variables in an `## Environment variables` table
      (variable, purpose, required, constructor override), the
      `aggregates` and `installs` stream schemas, and an `## API
      reference` section linking
      `https://support.appsflyer.com/hc/en-us/articles/207034346` (aggregate
      Pull API) and
      `https://support.appsflyer.com/hc/en-us/articles/360007530258` (raw
      data Pull API), plus a usage example showing `extract()` called
      with an `ExtractWindow` — verify: the table names each environment
      variable implemented in task 1.2 and the example imports names that
      exist — and seed `CHANGELOG.md` with the initial revision entry
      (endpoints, streams, and layout introduced by this change)

## 2. Transport and window mapping

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and per-stream request
      construction per design.md Decisions 2–3: aggregates →
      `GET https://hq.appsflyer.com/export/{app-id}/partners_by_date_report/v5`
      with `from`/`to` dates covering the window's calendar days and
      `timezone=UTC`; installs →
      `GET https://hq1.appsflyer.com/api/raw-data/export/app/{app-id}/installs_report/v5`
      with `from` = window start and `to` = window end rendered
      `yyyy-mm-dd hh:mm:ss`, `timezone=UTC`, `maximum_rows=1000000`;
      both send `Authorization: Bearer <token>` — verify with tests: the
      fake transport receives the expected paths, rendered bounds for both
      window shapes (day-aligned and mid-day), `timezone=UTC`, and the
      Bearer header
- [x] 2.2 Implement exact window filtering per design.md Decision 3:
      aggregates keep rows whose `date` UTC midnight is in `[start, end)`
      (boundary day fetched but excluded); installs re-check each row's
      `install_time` against `[start, end)` regardless of API bounds —
      verify with tests: aggregate boundary days kept/dropped, install
      boundaries at `start`, `end - 1 s`, and `end` kept/kept/dropped,
      and a historical window is independent of current time

## 3. Integrity gate, parsing, and projection

- [x] 3.1 Implement the integrity gate per design.md Decision 4: HTTP
      status check, non-CSV payload detection (`Limit reached`, HTML,
      plain text) naming the payload kind, CSV header must carry every
      declared column (else raise naming stream/column), every data row
      must match the header's column count (else raise naming the row
      index), and an `installs` row count equal to `maximum_rows` raising
      as truncation — verify with tests: each failure mode raises the
      expected message with zero batches emitted
- [x] 3.2 Implement CSV projection and emission per design.md Decision 5:
      `csv.DictReader` keyed by header labels, projection onto exactly the
      declared columns, date/timestamp/numeric/bool coercions (empty cell
      in a non-nullable column raises naming stream/column), buffer-then-
      emit across slices, deterministic sort by window timestamp then
      remaining declared columns with NULLs first, `from_pylist` batches
      of `_BATCH_ROWS = 10_000` — verify with tests: declared projection
      with ~70 undeclared default fields dropped, drift (added report
      column unchanged; declared column missing from header raises with
      zero batches), multi-slice failure emits zero batches, batching at
      `_BATCH_ROWS = 2`
- [x] 3.3 Write `tests/test_appsflyer_connector.py` covering the five
      mandated cases — populated window via
      `assert_connector_contract(AppsflyerConnector(...), window)` on
      both streams, empty window (header-only CSV yields zero batches
      with `spec.schema`), idempotent rerun (identical batches in
      identical order), error handling (401 naming the rejected token,
      `Limit reached` body, malformed/ragged CSV, cap-hit truncation), and
      schema drift (added report column leaves the stream unchanged;
      declared column missing raises with zero batches) — verify
      `pytest tests/test_appsflyer_connector.py` passes

## 4. Error handling and contract gate

- [x] 4.1 Implement error translation per design.md Decision 7: 401/403
      naming the rejected token, 404 naming the configured app id and
      endpoint, 429/`Limit reached` naming the report-generation quota
      with the body preserved, HTTP failures with status, endpoint, and
      body snippet (token stripped from any echoed URL) — verify with
      tests: each failure mode raises the expected message and zero
      batches are emitted
- [x] 4.2 Register an `AppsflyerConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, injecting a fake transport
      with fixture CSVs for the canonical window — verify the gate
      collects `AppsflyerConnector` and its canonical-window contract
      passes

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes.
- [x] 5.2 `pyrefly check src tests` passes.
- [x] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/appsflyer/spec.md`.
