# Proposal

## Why

Slack channels are a common operational record (approvals, incident timelines,
support handoffs) that teams want archived and queryable in their lakehouse.
balt has no Slack source; this change adds one, starting with the single
endpoint that returns a channel's message history.

## What Changes

- New connector package `src/balt/connectors/slack/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports `SlackConnector`,
  implementing the structural Connector protocol.
- Streams: one per configured channel (caller passes stream-name → channel-id
  pairs), extracted from `GET https://slack.com/api/conversations.history` with
  `oldest`/`latest` set from the window, `inclusive=true`, and cursor
  pagination; exact `[start, end)` filtering is enforced on each message's `ts`
  during batch construction (Slack's boundary flags are inclusive at both ends).
- The API returns messages newest-first; batches are emitted in ascending `ts`
  order so reruns are deterministic.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived from the
  Slack `ts` value); top-level channel messages only (thread replies are out of
  scope for this change).
- Configuration via constructor arguments falling back to
  `BALT_SLACK_BOT_TOKEN`, loaded through a `pydantic-settings` `BaseSettings`
  class (`SlackSettings`) that loads directly from the environment; HTTP via
  the standard library.
- Unit tests in `tests/test_slack_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus exact boundary filtering.

## Capabilities

### New Capabilities

- `connectors/slack`: window-bounded extraction of Slack channel messages as
  fixed-schema streams, covering window semantics (including exact half-open
  boundaries), projection/schema drift, configuration, deterministic ordering,
  cursor pagination, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it adds
  no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature release
  (0.2.0 → 0.3.0) covers all five connectors at release time.
- **Code**: new files only — `src/balt/connectors/slack/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_slack_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: `pydantic-settings>=2.6` added (env-var settings classes;
  core dependency rule amended 2026-12-26); HTTP remains standard library.
