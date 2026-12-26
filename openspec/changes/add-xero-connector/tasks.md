# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/xero/` with `__init__.py`
      re-exporting `XeroConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.xero import
      XeroConnector"`).
- [ ] 1.2 Declare `INVOICES_SPEC`, `CONTACTS_SPEC`, and `PAYMENTS_SPEC`
      in `schemas.py` (module-level frozen `StreamSpec` constants, fixed
      `pa.Schema` with `tz="UTC"` on `updated_date_utc`, `date32`
      document-date columns, derived `event_date` in `partition_by`, and
      the primary keys `invoice_id`/`contact_id`/`payment_id`) and verify
      with tests that `XeroConnector().streams()` returns exactly those
      three specs and that a schema violating the UTC/partition rules is
      rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the token refresh:
      `XeroSettings` (`BALT_XERO_CLIENT_ID`, `BALT_XERO_CLIENT_SECRET`,
      `BALT_XERO_TENANT_ID`, `BALT_XERO_REFRESH_TOKEN_FILE`),
      constructor-first precedence with env-var-named validation errors
      (zuora `_settings_error` pattern), refresh-token read from the
      configured file, form-encoded
      `POST https://identity.xero.com/connect/token` with HTTP Basic
      `client_id:client_secret` and `grant_type=refresh_token`,
      `access_token` validation, atomic persistence of the rotated
      refresh token back to the file (temp file + `os.replace`, mode
      0600; keep the previous value when the response omits
      `refresh_token`), `Authorization: Bearer` + `Xero-Tenant-Id` +
      `Accept: application/json` headers on data requests, GET-only
      against `api.xero.com`, and chained error translation (connection
      failures → `ConnectionError`, token-endpoint failure → chained
      error naming the token endpoint and refresh-token file, 401/403 →
      actionable authentication/scope error, 429 → error carrying
      `X-Rate-Limit-Problem`/`Retry-After`/`X-MinLimit-Remaining` with
      no retry, malformed token/JSON → `ValueError`) — verify with
      tests: env-only resolution, constructor overrides env, missing
      config names `BALT_XERO_CLIENT_ID`/`BALT_XERO_CLIENT_SECRET`/
      `BALT_XERO_TENANT_ID`/`BALT_XERO_REFRESH_TOKEN_FILE`, token
      request carries Basic auth and `grant_type=refresh_token`,
      rotated refresh token written to the file, token response without
      `access_token` raises, unreachable host preserves the original
      failure.
- [ ] 2.2 Implement the windowed paging pipeline per design.md:
      `where=UpdatedDateUTC>=DateTime(…) and UpdatedDateUTC<DateTime(…)`
      pre-filter with one-day widening on each side (single
      percent-encoding pass), explicit `page`/`pageSize=100` requests
      with no `order` parameter (API default
      `UpdatedDateUTC ASC, <id> ASC`), envelope validation (valid JSON
      with a `pagination` object; missing resource key = empty page),
      short-page and `pageCount` termination, exact client-side
      `[start, end)` re-check, per-page declared-column presence check
      with zero-batch failure, projection onto declared columns only
      (drop `LineItems`, `Warnings`, envelope metadata, any undeclared
      field), strict MSJSON `/Date(<ms><offset>)/` parsing for
      `updated_date_utc` with null-window-time exclusion, `YYYY-MM-DD`
      and MSJSON parsing for document dates, numeric-string amount
      coercion, final `(updated_date_utc, id)` sort, and
      `_BATCH_ROWS = 10_000` batch slices — verify with tests:
      query-string construction for all three streams (including the
      day widening), boundary records kept/dropped, termination on both
      a short page and the reported last page, malformed envelope
      raises with zero batches, and batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Write `tests/test_xero_connector.py` with a canned transport
      and a `tmp_path` token file covering the five required cases
      (populated window for all three streams via
      `assert_connector_contract`, empty window yielding zero batches
      with `spec.schema`, idempotent rerun producing identical batches,
      error handling for missing config / token failure / 401 / 429
      with rate-limit headers / malformed page body, schema drift: an
      extra source field leaves the stream unchanged and a declared
      column missing from every record raises naming stream/column with
      zero batches) plus pagination termination and refresh-token shape
      — verify `pytest tests/test_xero_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register an `XeroConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the four
      `BALT_XERO_*` variables, writing a refresh-token file, and
      monkeypatching the transport seam with a populated fake for all
      three streams — verify the gate collects `XeroConnector` and its
      canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/xero/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the four
      `BALT_XERO_*` variables; required scopes
      `accounting.transactions.read`, `accounting.contacts.read`,
      `offline_access`; the one-time authorization + refresh-token file
      rotation contract incl. the 60-day idle expiry and single-writer
      rule; the `invoices`/`contacts`/`payments` streams with their
      window fields and declared columns; `where` pre-filter,
      pagination, and 60-requests/min behavior; documented caveats —
      `UpdatedDateUTC` does not bump on every edit; usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial
      revision entry — verify the README's usage snippet imports names
      that exist and names the env vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.
