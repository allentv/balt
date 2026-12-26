# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/zendesk/` with `__init__.py`
      re-exporting `ZendeskConnector` and the `StreamSpec`s, plus
      `README.md`/`CHANGELOG.md` matching the salesforce connector layout
      (per design.md Decision 8) — `schemas.py` holds the module-level
      fixed specs for `tickets` (id, created_at, updated_at, status,
      priority, subject, assignee_id, requester_id, event_date) and
      `users` (id, created_at, updated_at, name, email, role, active,
      event_date) with tz="UTC" timestamps, nullable optional fields,
      non-empty primary key `id`, derived `event_date` from `updated_at`,
      `partition_by=("event_date",)`, default `overwrite_partition`, and
      `connector.py` holds `ZendeskConnector` with a module docstring
      documenting the endpoint, auth, and env vars — verify all five
      files exist, `python -c "from balt.connectors.zendesk import ZendeskConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps
      or an empty primary key.
- [ ] 1.2 Implement config resolution and stream lookup per design.md
      Decision 7: `ZendeskSettings` (`pydantic-settings`;
      `BALT_ZENDESK_BASE_URL`, `BALT_ZENDESK_EMAIL`,
      `BALT_ZENDESK_API_TOKEN`, field descriptions naming each variable),
      constructor `base_url`/`email`/`api_token` overrides, the fixed
      `tickets`/`users` stream set, and unknown-stream rejection — verify
      with tests: env used when the constructor omits, constructor
      overrides env, missing config names the `BALT_` variable, and an
      unknown stream raises listing `tickets` and `users`.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and request construction per
      design.md Decisions 3 and 7: `GET {base_url}/api/v2/incremental/{stream}/cursor.json`
      with `start_time` = floor of `window.start` in epoch seconds on the
      initial request and `cursor=<after_cursor>` on every follow-up, plus
      HTTP Basic `"<email>/token:<api_token>"` auth — verify with tests
      asserting the fake transport receives the expected URL, the
      window-derived `start_time`, cursor-only follow-ups, and the
      Authorization header.
- [ ] 2.2 Implement cursor pagination, window-end termination, exact
      filtering, and dedupe per design.md Decisions 3–5: follow
      `after_cursor` until `end_of_stream: true`, stop at the first
      record whose `updated_at >= window.end` without requesting another
      page, re-check exact `[start, end)` (keep `== start`, drop
      `== end`), and dedupe rows by `id` — verify with tests: a
      multi-page window emits every record and ends on `end_of_stream`,
      no page is requested after a record at `window.end`, boundary
      records are kept/dropped, a record repeated across pages is emitted
      once, and a window with no updates yields an empty result without
      error.
- [ ] 2.3 Implement spec-driven projection, ordering, and batching per
      design.md Decisions 5–6: drop undeclared response fields, raise
      naming stream/field when a declared field is absent from every
      record of a successful response (zero batches; a present JSON `null`
      is a NULL value), convert timestamps to tz-aware UTC with
      `event_date` derived from `updated_at`, sort by `(updated_at, id)`
      ascending, and emit batches of `_BATCH_ROWS = 10_000` — verify with
      tests: drift both ways (extra response field leaves the stream
      unchanged; declared field missing raises with zero batches),
      `updated_at` round-trips to the exact UTC timestamp and
      `event_date`, tied timestamps are ordered by `id`, and batching at
      `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_zendesk_connector.py` with sanitized inline
      JSON fixtures and a fake transport covering the five mandated cases
      (populated window via
      `assert_connector_contract(ZendeskConnector(...), window)`, empty
      window, idempotent rerun, error handling for rejected credentials /
      malformed payload, schema drift) plus the request-shape,
      pagination, early-stop, dedupe, config, and ordering assertions
      from tasks 2.1–2.3 — verify `pytest tests/test_zendesk_connector.py`
      passes.

## 3. Contract gate

- [ ] 3.1 Register a `ZendeskConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, injecting the fake
      transport with a populated fixture — verify the gate collects
      `ZendeskConnector` and its canonical-window contract passes.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/zendesk/README.md` (install note —
      no extra required, `BALT_ZENDESK_BASE_URL` /
      `BALT_ZENDESK_EMAIL` / `BALT_ZENDESK_API_TOKEN` environment
      variables with constructor overrides, API-token creation note, the
      incremental cursor export flow, the one-minute exclusion window and
      historical-window expectation, the `tickets`/`users` stream
      schemas, usage snippet with `ExtractWindow`, and an `## API
      reference` section linking the Incremental Exports, Using the
      Incremental Exports API, Authentication, Tickets, and Users pages)
      and seed `CHANGELOG.md` with the initial revision entry — verify
      the README's usage snippet imports names that exist and names the
      env vars implemented in task 1.2.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/zendesk/spec.md`.
