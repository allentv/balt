# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create the folder `src/balt/connectors/app_store_connect/` with
      the required layout — `__init__.py` (public re-exports of
      `AppStoreConnectConnector` and the declared `StreamSpec`s),
      `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`:
      `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec`
      constants for `sales` and `subscriptions` (tz="UTC" timestamps,
      `report_date` date32, `partition_by=("event_date",)` via the derived
      event day, default `overwrite_partition`) and `connector.py` holds
      `AppStoreConnectConnector` with a module docstring documenting the
      endpoint, JWT auth, and env vars — verify all five files exist,
      `python -c "from balt.connectors.app_store_connect import AppStoreConnectConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`AppStoreConnectSettings`: `issuer_id` ↔
      `BALT_APP_STORE_CONNECT_ISSUER_ID`, `key_id` ↔
      `BALT_APP_STORE_CONNECT_KEY_ID`, `private_key_path` ↔
      `BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH`, `vendor_number` ↔
      `BALT_APP_STORE_CONNECT_VENDOR_NUMBER`, every field carrying a
      description naming its variable) and implement config resolution,
      constructor-overrides-environment precedence, missing-value errors
      naming the `BALT_...` variable, `streams()`, and unknown-stream
      lookup — verify with tests: settings construct directly from env,
      env used when constructor omits, constructor overrides env, missing
      config names the variable, unknown stream lists configured names
- [ ] 1.3 Write `README.md` documenting the salesReports endpoint and the
      report-date window mapping (one request per window day, inclusive
      server-side date, exact client-side `[start, end)` filter on the
      report day, 404 = no report yet, nightly publish after midnight
      Pacific, sub-day window caveats), JWT authentication (issuer id,
      key id, `.p8` path, 20-minute tokens minted per extract) and every
      `BALT_APP_STORE_CONNECT_*` variable in an `## Environment
      variables` table (variable, purpose, required, constructor
      override), the `sales` and `subscriptions` stream schemas, the
      `app-store-connect` extra install line, and an `## API reference`
      section linking
      `https://developer.apple.com/documentation/appstoreconnectapi/get-v1-salesreports`
      and
      `https://developer.apple.com/help/app-store-connect/reference/reporting/summary-sales-report/`,
      plus a usage example showing `extract()` called with an
      `ExtractWindow` — verify: the table names each environment variable
      implemented in task 1.2 and the example imports names that exist —
      and seed `CHANGELOG.md` with the initial revision entry (endpoint,
      streams, and layout introduced by this change)

## 2. JWT authentication and transport

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and per-extract ES256 JWT
      minting per design.md Decision 3: read the `.p8` from the
      configured path, lazy-import `jwt` raising `ImportError` naming
      `balt-etl[app-store-connect]` when the extra is missing, encode
      with `algorithm="ES256"`, header `{"kid": key_id, "typ": "JWT"}`,
      payload `iss`/`iat`/`exp` (≤ 1200 s) /`aud="appstoreconnect-v1"`,
      sent as `Authorization: Bearer <jwt>` — verify with tests: a pinned
      test ES256 key decodes as ES256 with the expected `kid`, `iss`,
      `aud`, and `exp - iat <= 1200`, missing extra names
      `balt-etl[app-store-connect]`, and the key file contents never
      appear in exceptions
- [ ] 2.2 Implement per-date report requests per design.md Decision 4:
      `GET https://api.appstoreconnect.apple.com/v1/salesReports` with
      URL-encoded `filter[reportDate]`, `filter[frequency]=DAILY`,
      stream-specific `filter[reportType]`/`filter[reportSubType]`/
      `filter[version]`, `filter[vendorNumber]`, `Accept:
      application/a-gzip`, and Bearer auth — verify with tests: the fake
      transport receives the expected URL/params/header for a window
      spanning two dates, non-404 HTTP failures raise with status,
      endpoint, and body snippet (and zero batches), and a JSON:API error
      body's first title/detail is included in the message

## 3. Windowed extraction, parsing, and projection

- [ ] 3.1 Implement TSV handling per design.md Decision 6: gzip magic
      sniffing (`1f 8b`), `csv.DictReader(delimiter="\t")` keyed by the
      header labels, projection onto exactly the declared columns,
      `MM/DD/YYYY` → date32 `report_date`, `DECIMAL(18,2)` columns →
      float64, header missing a declared column raising naming
      stream/column with zero batches, non-TSV payloads raising, and 404
      dates contributing zero rows — verify with tests: declared
      projection with extra Apple columns dropped, malformed payload
      raises, missing declared header column raises with zero batches,
      and a 404 date alongside populated dates yields only the populated
      rows
- [ ] 3.2 Implement the window loop and emission per design.md Decisions
      4, 5, 9: dates derived only from `ExtractWindow` (never wall clock),
      exact half-open filter on each row's report day (end boundary day
      fetched but excluded), buffer-then-emit across all dates,
      deterministic sort by `report_date` then remaining declared columns
      with NULLs ordered first, `from_pylist` batches of
      `_BATCH_ROWS = 10_000` — verify with tests: boundary days
      kept/dropped per the half-open rule, historical window independent
      of current time, failure on a later date emits zero batches,
      multi-day rerun of the same window is byte-identical, batching at
      `_BATCH_ROWS = 2`, and sub-day windows synthesize no rows
- [ ] 3.3 Keep the two stream bindings (`sales` → SALES/SUMMARY/DAILY/
      1_0, `subscriptions` → SUBSCRIPTION/SUMMARY/DAILY/1_3) with their
      own declared field lists per stream — verify with a test: each
      stream's requests carry its own filter combination and each emitted
      batch's schema equals that stream's `spec.schema`
- [ ] 3.4 Write `tests/test_app_store_connect_connector.py` with sanitized
      inline TSV fixtures and a fake transport covering the five mandated
      cases — populated window via
      `assert_connector_contract(AppStoreConnectConnector(...), window)`,
      empty window (zero-row extract with `spec.schema`), idempotent
      rerun (two extracts of the same window emit identical batches in
      identical order), error handling (missing extra, HTTP failure,
      malformed TSV), and schema drift (added report column leaves the
      stream unchanged; declared column missing raises with zero batches)
      — verify `pytest tests/test_app_store_connect_connector.py` passes

## 4. Contract gate and dependencies

- [ ] 4.1 Register an `AppStoreConnectConnector` factory in `_FACTORIES`
      of `tests/test_connector_contract_gate.py`, injecting a fake
      transport with fixture reports for the canonical window — verify
      the gate collects `AppStoreConnectConnector` and its
      canonical-window contract passes
- [ ] 4.2 Add `app-store-connect = ["pyjwt[crypto]>=2.8"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"pyjwt[crypto]>=2.8"` to `dev` in `pyproject.toml` — verify the
      file parses and the extra name matches the missing-extra error from
      task 2.1

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/app-store-connect/spec.md`.
