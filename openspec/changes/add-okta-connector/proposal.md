# Proposal

## Why

Okta is the system of record for a tenant's workforce identities, and its
System Log is the audit trail for every authentication and administration
event, but balt has no Okta source: teams must export users and log
events manually before balt can load them. This change adds a connector
that extracts window-bounded, fixed-schema streams from the Okta REST
API so pipelines can load identity and audit data into Iceberg, Delta,
or flat files.

## What Changes

- New connector package `src/balt/connectors/okta/` with the standard
  connector layout: `__init__.py` re-exporting `OktaConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/jira connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `OktaConnector` implements the structural Connector protocol with two
  fixed streams:
  - `users` — `GET /api/v1/users` with a server-side
    `search=created ge "…" and created lt "…"` pre-filter, windowed
    half-open `[start, end)` on the immutable `created` timestamp;
  - `logs` — `GET /api/v1/logs` issued as a bounded System Log query
    (`since`/`until`, `sortOrder=ASCENDING`), windowed half-open on
    `published`.
  Both streams follow the API's `Link: rel="next"` cursor pagination
  verbatim (opaque `after` cursors; `limit=200` for users, `limit=1000`
  for logs), re-check every record against the exact half-open window
  client-side, and emit deterministic 10,000-row batches sorted by
  `(time, id)`. Okta's cursor pagination has no result cap, so — unlike
  the Auth0 connector — no result-cap window splitting is required.
- Authentication via the `SSWS` API-token scheme
  (`Authorization: SSWS <token>`), configured through
  `BALT_OKTA_ORG_URL` and `BALT_OKTA_API_TOKEN` (constructor arguments
  win); config errors name the environment variable and failures raise
  chained errors.
- HTTP uses only the standard library behind an injectable transport
  seam that surfaces the body plus the `Link` response header (house
  rule: core stays pyarrow + pydantic-settings). **No third-party SDK,
  therefore no new `balt-etl[okta]` extra** — nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_okta_connector.py` with a mocked transport,
  covering the five required cases plus URL/query construction,
  boundary filtering, cursor-pagination termination, and error
  translation (401/403, 429 with rate-limit headers, malformed JSON);
  plus an `OktaConnector` factory registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/okta` — window-bounded extraction from the Okta REST
  API: window semantics on immutable time fields, fixed stream schemas
  and projection, deterministic cursor pagination, SSWS token
  configuration, zero-row streams, deterministic reruns, rate-limit and
  failure translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport, pydantic-settings already
  core), so even `[project.optional-dependencies]` is untouched — there
  is no `okta` extra to declare.
- **Files:** new `src/balt/connectors/okta/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_okta_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
