# Proposal

## Why

Mailgun is a widely used email delivery platform whose Events and Messages
APIs hold the delivery record teams want queryable next to the rest of their
pipeline data. balt has no Mailgun source, so today that record must be
exported with ad-hoc scripts. This change adds a window-bounded Mailgun
connector.

## What Changes

- Add a `mailgun` source connector that extracts window-bounded streams
  from the Events and Messages APIs (`GET /v3/{domain}/events` and
  `GET /v3/{domain}/messages`): request bounds (`begin`/`end`, epoch
  seconds) derive solely from `ExtractWindow`, `paging.next` URLs are
  followed until exhausted, and every record is re-checked against the
  half-open interval `[start, end)` on its timestamp, so reruns of an
  unchanged domain are identical.
- Two fixed-schema streams declared as module-level `StreamSpec` constants
  in `schemas.py` (the postgres house pattern):
  - `events` — `GET /v3/{domain}/events?begin=…&end=…&ascending=yes&limit=300`,
    windowed on the event `timestamp` (epoch seconds, fractional); columns
    project the declared subset of the event payload (`id`, `event`,
    `recipient`, subject/from from `message.headers`, `severity`, `tags`).
  - `messages` — `GET /v3/{domain}/messages?begin=…&end=…`, windowed on the
    stored message's `timestamp`; columns project the declared subset
    (`id`, `event`, `recipient`, headers, `method`, `severity`,
    `storage.url`).
- Deterministic emission ordered by `(timestamp, id)` ascending per stream,
  derived from the source itself, so an unchanged window yields identical
  batches.
- Configuration via `BALT_MAILGUN_API_KEY` and `BALT_MAILGUN_DOMAIN`
  through a pydantic-settings `MailgunSettings` class with constructor
  overrides, plus optional `BALT_MAILGUN_API_BASE` (default
  `https://api.mailgun.net`; EU regions use `https://api.eu.mailgun.net`).
  Authentication uses Mailgun's documented mechanism — HTTP Basic with
  username `api` and the API key as password — sent on every request; the
  key never appears in URLs or logs. HTTP stays standard-library `urllib`
  behind an injectable `transport=` seam — no SDK, so **no optional extra
  is needed** (ADR 0003 allows an extra only when a vendor SDK is genuinely
  required).
- `tests/test_mailgun_connector.py` covering the five mandated cases plus
  boundary filtering, `paging.next` traversal, header projection, and
  deterministic ordering against a faked transport, plus a
  `_mailgun_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/mailgun` — window-bounded extraction from the Mailgun Events
  and Messages APIs: window semantics (half-open on event/message
  timestamps, window-derived `begin`/`end`), `paging.next` pagination,
  fixed-schema projection and schema-drift rules, configuration (API key +
  domain, regional base URL, Basic auth), zero-row windows, deterministic
  ordering, and API failure translation.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract, so no SPEC.md edit is a task
  here.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the connector package itself. Core dependencies stay `pyarrow` +
  `pydantic-settings`; no optional extra is introduced because HTTP comes
  from the standard library (ADR 0003's extra mechanism is unused).
- **Files:** new `src/balt/connectors/mailgun/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_mailgun_connector.py`, and a `_mailgun_contract_case` factory
  in `tests/test_connector_contract_gate.py`. No changes to
  `contracts.py`, `testing.py`, or the writers; the contract gate discovers
  the connector structurally.
