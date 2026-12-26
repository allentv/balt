# Changelog — Twilio connector

Notable changes to `balt.connectors.twilio`, newest first.

## [Unreleased]

### Added

- Initial revision: `TwilioConnector` extracting the window-bounded
  `usage_records` and `messages` streams from the Twilio REST API —
  `GET /2010-04-01/Accounts/{AccountSid}/Usage/Records/Daily.json`
  (inclusive GMT `StartDate`/`EndDate` day bounds with an exact
  client-side `[start, end)` filter on `start_date`) and
  `GET /2010-04-01/Accounts/{AccountSid}/Messages.json`
  (`DateSent>=`/`DateSent<=` day prefilter with an exact client-side
  filter on the parsed `date_sent`; `date_created` is a declared column
  but not the window key because the Messages list exposes no
  `DateCreated` filter), `next_page_uri` pagination with zero-batch
  failure semantics, deterministic (`start_date`, `category`) /
  (`date_sent`, `sid`) ordering, HTTP Basic authentication via
  `BALT_TWILIO_ACCOUNT_SID`/`BALT_TWILIO_AUTH_TOKEN` loaded through a
  `pydantic-settings` `TwilioSettings` class, and the standard connector
  layout introduced by this change: `__init__.py`, `schemas.py`,
  `connector.py`, `README.md`, and `CHANGELOG.md`.
