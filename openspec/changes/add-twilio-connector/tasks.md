# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create the folder `src/balt/connectors/twilio/` with the required
      layout — `__init__.py` (public re-exports only: `TwilioConnector` and
      the declared `StreamSpec`s), `schemas.py`, `connector.py`,
      `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed
      `pa.Schema`/`StreamSpec` constants for `usage_records` (`category`,
      `description` nullable, `start_date`/`end_date` timestamp us UTC,
      `count` int64, `price` float64, `price_unit`, derived `event_date`,
      `partition_by=("event_date",)`, default `overwrite_partition`) and
      `messages` (`sid`, `date_created`, `date_sent` nullable, `from`, `to`,
      `direction`, `status`, `body` nullable, `price` nullable float64,
      `num_segments` nullable int64, `error_code` nullable int64,
      `error_message` nullable, derived `event_date`, same partitioning) —
      verify all five files exist,
      `python -c "from balt.connectors.twilio import TwilioConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps.
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`TwilioSettings`, `env_prefix="BALT_TWILIO_"`:
      `account_sid` ↔ `BALT_TWILIO_ACCOUNT_SID`, `auth_token` ↔
      `BALT_TWILIO_AUTH_TOKEN`, every field description naming its variable)
      and implement config resolution (constructor arguments override the
      settings, missing value raises naming the `BALT_...` variable, HTTP
      Basic header built from sid:token and never logged), `streams()`, and
      unknown-stream lookup — verify with tests: settings construct directly
      from env, env used when constructor omits, constructor overrides env,
      missing config names the variable, unknown stream lists declared
      names, Basic header encodes the configured credentials.
- [ ] 1.3 Write `README.md` documenting the two endpoints and their window
      mappings (usage records: inclusive GMT `StartDate`/`EndDate` day
      bounds plus exact client-side `[start, end)` filter on `start_date`,
      sub-day semantics; messages: `DateSent>=`/`DateSent<=` day prefilter
      plus exact client-side filter on `date_sent`, including the recorded
      fact that the Messages list exposes no `DateCreated` filter per
      Twilio's official OpenAPI spec, so `date_created` is a column but not
      the window key), authentication (HTTP Basic, account sid + auth token)
      and every `BALT_TWILIO_*` variable in an `## Environment variables`
      table (variable, purpose, required, constructor override), the two
      stream schemas, an `## API reference` section linking
      `https://www.twilio.com/docs/usage/api/usage-record` and
      `https://www.twilio.com/docs/messaging/api/message-resource` (verify
      the exact docs URLs resolve), and a usage example showing `extract()`
      called with an `ExtractWindow` — verify the table names each
      environment variable implemented in task 1.2.
- [ ] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry
      (endpoints, streams, and layout introduced by this change) — verify
      the changelog's first entry describes the `usage_records` and
      `messages` streams.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and request construction per design.md
      Decisions 2–4:
      `GET https://api.twilio.com/2010-04-01/Accounts/{AccountSid}/Usage/Records/Daily.json`
      with window-derived inclusive `StartDate`/`EndDate` (GMT dates),
      `IncludeSubaccounts=false`, `PageSize=1000`; and
      `GET .../Messages.json` with `DateSent%3E=<start date>` /
      `DateSent%3C=<end date>` day bounds and `PageSize=1000`; both with
      `Authorization: Basic base64(account_sid:auth_token)` — verify with
      tests asserting the fake transport receives the expected URLs,
      window-derived date parameters (never wall-clock values), and the
      Basic header.
- [ ] 2.2 Implement the exact client-side `[start, end)` filters: usage
      rows selected on `start_date`'s UTC midnight (inclusive `EndDate`
      never leaks the end day; sub-day windows emit no synthesized row) and
      messages selected on `date_sent` parsed from RFC 2822 GMT (null
      `date_sent` never emitted; a message created inside but sent outside
      the window is excluded) — verify with tests: boundary rows
      kept/dropped for both streams, null `date_sent` skipped without
      error, historical window independent of current time.
- [ ] 2.3 Implement `next_page_uri` pagination per design.md Decision 5:
      follow `https://api.twilio.com<next_page_uri>` with the original
      query string dropped until it is null, collecting every page before
      emission so a failure on any later page raises with zero batches —
      verify with tests: multi-page window emits every matching record
      exactly once, `null` termination stops paging, failed later page
      emits zero batches.
- [ ] 2.4 Implement spec-driven projection, ordering, and batching:
      parse only declared keys (undeclared fields such as `media_url`,
      `uri`, `more_info` dropped), mandatory fields (`category`,
      `start_date`, `end_date` / `sid`, `date_created`, `from`, `to`,
      `direction`, `status`) raise naming stream and field when missing
      before any batch, string `price` converted to declared float64,
      nullable fields absent → NULL, rows sorted by (`start_date`,
      `category`) / (`date_sent`, `sid`), `from_pylist` slices of
      `_BATCH_ROWS = 10_000` — verify with tests: string-price conversion,
      declared-missing field raises with zero batches, added response field
      leaves the stream unchanged, deterministic ordering under shuffled
      API order, batching at `_BATCH_ROWS = 2`.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for Twilio error payloads (`code` +
      `message` + status, including auth failure 20003), HTTP-level
      failures, and malformed JSON — verify with tests: each failure mode
      raises the expected error type and message, and no batch is emitted
      from a failed page.

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_twilio_connector.py` with sanitized inline JSON
      fixtures and a fake transport covering the populated-window case via
      `assert_connector_contract(TwilioConnector(...), window)` — verify
      the contract test passes for both streams.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema` for each stream.
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order.
- [ ] 4.4 Cover schema drift: an undeclared field added to a response row
      leaves the stream unchanged, and a declared field missing from a row
      raises with zero batches emitted — verify both drift tests pass.

## 5. Contract gate

- [ ] 5.1 Register a `TwilioConnector` factory (`_twilio_contract_case`) in
      `_FACTORIES` of `tests/test_connector_contract_gate.py`,
      monkeypatching the transport seam with populated fakes for both
      streams — verify the gate collects `TwilioConnector` and its
      canonical-window contract passes.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
