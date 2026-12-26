# Changelog — Slack connector

Notable changes to `balt.connectors.slack`, newest first.

## [Unreleased]

### Added

- Initial release: `SlackConnector` extracting window-bounded, fixed-schema
  per-channel message streams from
  `GET https://slack.com/api/conversations.history` with cursor pagination,
  exact half-open `[start, end)` boundary filtering, ascending `ts` ordering,
  `BALT_SLACK_BOT_TOKEN` configuration, and stdlib HTTP behind an injectable
  `transport=` seam. Streams bind via `channels={"<stream>": "<channel-id>"}`.
  Standard connector layout introduced: `__init__.py` (public re-exports),
  `schemas.py`, `connector.py`, `README.md`, and `CHANGELOG.md`.
- Environment configuration composed with `SlackSettings`, a
  `pydantic-settings` `BaseSettings` class: `bot_token` maps to
  `BALT_SLACK_BOT_TOKEN`, its field description names the variable, and an
  explicit constructor `token` still wins over the environment.
