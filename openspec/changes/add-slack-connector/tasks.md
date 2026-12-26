# Tasks

## 1. Scaffold and stream declarations

- [ ] 1.1 Create the folder `src/balt/connectors/slack/` with the required layout — `__init__.py` (public re-exports only), `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`: `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec` for one stream per configured channel (tz="UTC" timestamps from `ts`, derived `event_date`, `partition_by=("event_date",)`, default `overwrite_partition`) and `connector.py` holds `SlackConnector` plus its stream-binding dataclass (spec + channel id) with a module docstring documenting the endpoint, auth, and env vars — verify all five files exist, `python -c "from balt.connectors.slack import SlackConnector"` succeeds, and `StreamSpec` construction raises on non-UTC timestamps
- [ ] 1.2 Implement config resolution (constructor `token` overrides `BALT_SLACK_BOT_TOKEN`, missing value raises naming the variable), the `channels={"<stream>": "<channel-id>"}` binding, `streams()`, and unknown-stream lookup — verify with tests: env used when constructor omits, constructor overrides env, missing config names the variable, unknown stream lists configured names
- [ ] 1.3 Write `README.md` documenting the endpoint and window mapping (including exact boundary handling), authentication and `BALT_SLACK_BOT_TOKEN`, the stream-to-channel binding and stream schema, and a usage example — verify: the README names the environment variable handled in task 1.2 and shows `extract()` called with an `ExtractWindow`
- [ ] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry (endpoint, stream binding, and layout introduced by this change) — verify: the changelog exists and its first entry describes the per-channel message streams

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default, `transport=` constructor arg) and request construction (`GET https://slack.com/api/conversations.history` with `channel`, `oldest=start`, `latest=end`, `inclusive=true`, `limit`, `cursor`; Bearer auth) — verify with a test asserting the fake transport receives the expected URL, Authorization header, and boundary parameters
- [ ] 2.2 Implement cursor pagination until `next_cursor` is empty, client-side exact `[start, end)` filter on parsed `ts` (keep `ts == start`, drop `ts == end`), spec-driven parsing (missing declared field raises before any batch, undeclared fields such as `blocks`/`attachments` dropped), and ascending-`ts` ordering after collecting pages (batches of 10,000) — verify with tests: boundary messages at `start`/`end` kept/dropped, newest-first pages emit ascending once, multi-cursor window emits all messages, declared-missing-field raises with zero batches
- [ ] 2.3 Derive `ts_utc` and `event_date` from the raw Slack `ts` string with microsecond precision — verify with a test: a `ts` of `[PHONE].123456` round-trips to the exact UTC timestamp and date in the emitted batch

## 3. Error handling

- [ ] 3.1 Raise actionable errors for `ok: false` responses (including `invalid_auth`, `channel_not_found`, `missing_scope`, `rate_limited`) with the Slack error code, HTTP-level failures, and malformed JSON — verify with tests: each failure mode raises the expected error type and message, and no batch is emitted from a failed page

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_slack_connector.py` with sanitized inline JSON fixtures and a fake transport covering the populated-window case via `assert_connector_contract(SlackConnector(...), window)` — verify: the contract test passes and returns the expected row counts per configured channel
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes with schema equal to `spec.schema`
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window emit identical batches in identical order
- [ ] 4.4 Cover schema drift: an undeclared field added to a message payload leaves the stream unchanged, and a declared field missing from the payload raises with zero batches emitted — verify: both drift tests pass

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes with no new findings
- [ ] 5.2 `pyrefly check src tests` passes with no new findings
- [ ] 5.3 `pytest -m "not integration"` passes, including `tests/test_connector_contract_gate.py` discovering the new connector

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the delta landed in `openspec/specs/connectors/slack/spec.md`.
