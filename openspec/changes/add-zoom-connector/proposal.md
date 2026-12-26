# Proposal

## Why

Zoom accounts carry a rich operational record — user directories, meeting
definitions, and cloud recordings — that teams want archived and queryable
in their lakehouse alongside the rest of their SaaS data. balt has no Zoom
source; this change adds one, covering the three read endpoints that map
cleanly onto window-bounded extraction.

## What Changes

- New connector package `src/balt/connectors/zoom/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md`, and `CHANGELOG.md`;
  `__init__.py` exports `ZoomConnector`, implementing the structural
  Connector protocol.
- Three fixed streams with module-level `pa.Schema` definitions in
  `schemas.py` (tz="UTC" timestamps), all windowed from `ExtractWindow`
  alone (half-open `[start, end)`, never wall clock) on their creation
  event time:
  - `users` from `GET /users`, windowed on `created_at`;
  - `meetings` from `GET /users/{userId}/meetings` for each account user,
    windowed on `created_at`;
  - `recordings` (one row per recording file) from
    `GET /users/{userId}/recordings`, windowed on `recording_start`, with
    the API's date-only `from`/`to` filter pre-sliced into non-overlapping
    day ranges derived from the window (max one month per request) and the
    exact half-open filter enforced client-side.
- Pagination via `next_page_token` at the documented maximum page size;
  deterministic emission order per stream (`(created_at, id)` for users,
  `(created_at, user_id, id)` for meetings, `(recording_start, uuid, …)` for
  recordings) so reruns are byte-identical.
- Configuration via constructor argument falling back to
  `BALT_ZOOM_ACCESS_TOKEN`, loaded through a `pydantic-settings`
  `BaseSettings` class (`ZoomSettings`); the connector sends
  `Authorization: Bearer <token>` and does not mint or refresh tokens
  itself. HTTP uses the standard library (`urllib`) behind an injectable
  `transport=` seam — **no new optional extra**.
- Unit tests in `tests/test_zoom_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus pagination, date-chunking, boundary
  filtering, and deterministic ordering, plus a `_zoom_contract_case`
  factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/zoom` — window-bounded extraction of Zoom users, meetings,
  and recordings as fixed-schema streams: window semantics (exact half-open
  boundaries, date-range pre-slicing for recordings), pagination, per-user
  enumeration, projection/schema drift, configuration, deterministic
  ordering, and API error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all — HTTP stays standard library per the core dependency
  rule, so `pyproject.toml` is untouched.
- **Files:** new `src/balt/connectors/zoom/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_zoom_connector.py`, plus a `_zoom_contract_case` factory
  in `tests/test_connector_contract_gate.py`. `contracts.py`,
  `testing.py`, and the writers are untouched; the contract gate discovers
  the connector structurally.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no optional
  extra is added for this connector.
