# Proposal

## Why

Kisi is the system of record for an organization's physical access control
— doors (locks), access groups, members, and the audit event history — but
balt has no Kisi source, so teams export this data manually before balt
can load it. This change adds a connector that extracts window-bounded,
fixed-schema streams from the official Kisi REST API so pipelines can load
access-control and audit data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/kisi/` with the standard
  connector layout: `__init__.py` re-exporting `KisiConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` — the
  fixed-schema SaaS API pattern of the buildkite/ashby connectors
  (module-level frozen `StreamSpec` constants, no caller-declared
  bindings).
- `KisiConnector` implements the structural Connector protocol with four
  fixed streams, each windowed half-open `[start, end)` on an immutable
  `created_at`:
  - `groups` — `GET /groups`, projected onto declared group columns;
  - `users` — `GET /users` (Kisi's member records; the older
    `GET /members` is marked deprecated in the official OpenAPI);
  - `locks` — `GET /locks` (Kisi's "doors");
  - `events` — the organization's access/audit event history through
    `POST /event_sets` (ISO-8601 creation-date `interval` pre-filter,
    maximum 90 days) plus cursor pagination on `GET /event_sets/{id}`,
    the documented successor of the retired `GET /events` endpoint.
  The three entity streams are fetched with deterministic offset
  pagination and filtered exactly client-side (their endpoints expose no
  server-side time filter); the `events` stream re-checks every record
  against the exact half-open window and splits windows wider than the
  90-day interval cap at the midpoint. All streams sort windowed rows by
  `(created_at, id)` before emitting deterministic 10,000-row batches.
- Authentication via the `Authorization: KISI-LOGIN <api_key>` header
  configured through `BALT_KISI_API_KEY` (constructor arguments win);
  config errors name the environment variable and connection/API
  failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[kisi]` extra** — nothing changes in
  `pyproject.toml`.
- Excluded because they are not verifiably exposed (or not windowable):
  access levels (not a Kisi API resource), visits (no such endpoint),
  `presences`/`logins`/`reports`/`guests` — rationale in design.md, the
  same precedent as auth0's timestamp-less `connections` exclusion.
- Unit tests in `tests/test_kisi_connector.py` with a mocked transport
  covering the five required cases plus URL/query construction, interval
  construction and the 90-day split, cursor pagination, event-set status
  polling, boundary filtering, and schema drift; plus a `KisiConnector`
  factory registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/kisi` — window-bounded extraction from the Kisi REST API:
  window semantics on immutable creation times, fixed stream schemas and
  projection, offset and cursor pagination with the 90-day event-set
  interval split, read-only request posture, API-key configuration,
  zero-row streams, deterministic reruns, rate-limit and failure
  translation, and schema-drift rules.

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
  is no `kisi` extra to declare.
- **Files:** new `src/balt/connectors/kisi/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_kisi_connector.py`, and the `tests/contract_cases/kisi.py`
  entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
