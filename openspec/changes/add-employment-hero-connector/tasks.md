# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/employment_hero/` with `__init__.py`
      re-exporting `EmploymentHeroConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package imports
      (`python -c "from balt.connectors.employment_hero import EmploymentHeroConnector"`).
- [ ] 1.2 Declare `EMPLOYEES_SPEC` and `LEAVE_REQUESTS_SPEC` in
      `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `start_date`/`termination_date`/
      `updated_at` for employees and `start_date`/`end_date`/`created_at`/
      `updated_at`/`edited_at`/`processed_at` for leave requests, derived
      `event_date` in `partition_by` for both streams) and verify with
      tests that `EmploymentHeroConnector().streams()` returns exactly
      those two specs and that a schema violating the UTC/partition rules
      is rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the refresh-token exchange:
      `EmploymentHeroSettings` (`BALT_EMPLOYMENT_HERO_CLIENT_ID`,
      `BALT_EMPLOYMENT_HERO_CLIENT_SECRET`,
      `BALT_EMPLOYMENT_HERO_REFRESH_TOKEN`,
      `BALT_EMPLOYMENT_HERO_ORGANISATION_ID`), constructor-first
      precedence, `POST https://oauth.employmenthero.com/oauth2/token`
      with query `grant_type=refresh_token&refresh_token=…` and
      form-encoded `client_id`/`client_secret` body (per design.md
      Decision 9), `access_token` validation, bearer headers on data
      requests, and chained error translation (connection failures →
      `ConnectionError`, 401/403 → actionable authentication error,
      malformed token/JSON → `ValueError`) — verify with tests:
      env-only resolution, constructor overrides env, missing config
      names each `BALT_EMPLOYMENT_HERO_*` variable, token request carries
      the right URL/`grant_type`/refresh token, token response without
      `access_token` raises, unreachable host preserves the original
      failure.
- [ ] 2.2 Implement the shared windowed paging pipeline per design.md:
      `employees` with `updated_since = start − 1s` pre-filter windowed
      on `updated_at`, `leave_requests` with `submitted_from`/
      `submitted_to` date bounds widened ±1 day windowed on `created_at`,
      `page_index`/`item_per_page=100` offset pagination terminating on
      an empty page or `page_index > total_pages`, cross-page
      de-duplication by `id`, exact client-side `[start, end)` re-check,
      per-page declared-column presence check with zero-batch failure,
      projection onto declared columns only, strict timestamp parsing
      with null-window-time exclusion, final `(time, id)` sort, and
      10,000-row batch slices — verify with tests: query-string
      construction for both streams, boundary records kept/dropped,
      terminal-page conditions, de-duplication of a record seen on two
      pages, and batching at `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_employment_hero_connector.py` with a canned
      transport covering the five required cases (populated window for
      both streams via `assert_connector_contract`, empty window yielding
      zero batches with `spec.schema`, idempotent rerun producing
      identical batches, error handling for missing config / 401 / 429 /
      malformed envelope body, schema drift: an extra source field leaves
      the stream unchanged and a declared column missing from every
      record raises naming stream/column with zero batches) plus
      pagination termination and token-request shape — verify
      `pytest tests/test_employment_hero_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register an `EmploymentHeroConnector` factory in `_FACTORIES`
      of `tests/test_connector_contract_gate.py`, setting the four
      `BALT_EMPLOYMENT_HERO_*` variables and monkeypatching the transport
      seam with a populated fake for both streams — verify the gate
      collects `EmploymentHeroConnector` and its canonical-window
      contract passes.
- [ ] 3.2 Expand `src/balt/connectors/employment_hero/README.md` (install
      note — no extra required, plain `pip install balt-etl`; the four
      `BALT_EMPLOYMENT_HERO_*` variables; out-of-band PKCE provisioning
      of the refresh token and where to find `organisation_id`; the
      `employees`/`leave_requests` streams with their window fields and
      declared columns; pagination/pre-filter/de-duplication behavior;
      rate limits; usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the
      README's usage snippet imports names that exist and names the env
      vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
