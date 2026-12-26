# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/navan/` with `__init__.py`
      re-exporting `NavanConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.navan import
      NavanConnector"`).
- [ ] 1.2 Declare `TRANSACTIONS_SPEC` and `AUDIT_LOGS_SPEC` in
      `schemas.py` (module-level frozen `StreamSpec` constants: fixed
      `pa.Schema` with `transaction_date` as `pa.date32()` partition key
      on `transactions`, `event_timestamp` as `pa.timestamp(...,
      tz="UTC")` with derived `event_date` partition column on
      `audit_logs`, dotted `event_details.*` columns, `primary_key` set
      on `id` / `audit_log_uuid`, default `overwrite_partition`) and
      verify with tests that `NavanConnector().streams()` returns
      exactly those two specs and that a schema violating the
      UTC/partition rules is rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the token exchange:
      `NavanSettings` (`BALT_NAVAN_CLIENT_ID`, `BALT_NAVAN_CLIENT_SECRET`,
      `BALT_NAVAN_REGION` with `US`/`EU` defaulting to `US`),
      constructor-first precedence, region-derived token host
      (`app.navan.com` vs `app-fra.navan.com`) and `X-ta-region=EU`
      header, form-encoded client-credentials POST with **no `scope`
      parameter**, `access_token` validation, bearer headers on data
      requests, and chained error translation (connection failures →
      `ConnectionError`, 401/403 → actionable authentication/eligibility
      error, malformed token/JSON → `ValueError`) — verify with tests:
      env-only resolution, constructor overrides env, missing config
      names `BALT_NAVAN_CLIENT_ID`/`BALT_NAVAN_CLIENT_SECRET`/
      `BALT_NAVAN_REGION`, token request carries the right URL,
      `grant_type`, and no `scope`, token response without
      `access_token` raises, invalid region names the env var,
      unreachable host preserves the original failure.
- [ ] 2.2 Implement the shared windowed paging pipeline per design.md:
      deterministic half-open slicing (≤90-day slices for `transactions`
      with ±1-day-padded `transaction_date.from`/`.to`, ≤30-day slices
      for `audit_logs` with verbatim RFC-3339 `from`/`to`), keyset
      `cursor` loop to `has_next == false` (documented `size=500` only
      for `audit_logs`), exact client-side `[start, end)` re-check with
      null-window-time exclusion, per-page declared-column presence
      check with zero-batch failure, projection onto declared columns
      only, strict date/RFC-3339 parsing naming stream and column,
      final `(time, id)` sort, and 10,000-row batch slices — verify
      with tests: query-string construction for both streams, boundary
      records kept/dropped including day-midnight semantics, slices
      across the 90-/30-day thresholds emit every record exactly once,
      cursor termination, and batching at `_BATCH_ROWS=2`.
- [ ] 2.3 Write `tests/test_navan_connector.py` with a canned transport
      covering the five required cases (populated window for both
      streams via `assert_connector_contract`, empty window yielding
      zero batches with `spec.schema`, idempotent rerun producing
      identical batches, error handling for missing config / 401 / 403
      eligibility / 429 with response headers and `ta-request-uuid` /
      400 surfacing the API `message` / malformed JSON body, schema
      drift: an extra source field leaves the stream unchanged and a
      declared column missing from every record raises naming
      stream/column with zero batches) — verify
      `pytest tests/test_navan_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `NavanConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the three
      `BALT_NAVAN_*` variables and monkeypatching the transport seam
      with a populated fake for both streams (a `transaction_date` of
      `2026-01-01` and an `event_timestamp` inside the canonical hour)
      — verify the gate collects `NavanConnector` and its
      canonical-window contract passes.
- [ ] 3.2 Expand `src/balt/connectors/navan/README.md` (install note —
      no extra required, plain `pip install balt-etl`; the three
      `BALT_NAVAN_*` variables and the EU header behavior; credential
      self-provisioning via Navan Admin → Settings → Integrations; the
      `transactions`/`audit_logs` streams with their window fields and
      declared columns; the 93-/31-day range caps, two-month lookback,
      future-`to`, and 4-hour freshness constraints; cursor
      pagination/slicing behavior; usage snippet with `ExtractWindow`)
      and seed `CHANGELOG.md` with the initial revision entry — verify
      the README's usage snippet imports names that exist and names the
      env vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-navan-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/navan/spec.md` exists afterwards.
