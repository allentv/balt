# Proposal

## Why

Segment is the event gateway for most product data stacks, and its
Protocols tracking plans define the contract every event must satisfy —
yet plan definitions and their validation rules are not a balt source:
teams copy them out of the Segment app by hand before they can version,
audit, or analyze them downstream. This change adds a connector that
extracts window-bounded, fixed-schema streams from Segment's public HTTP
API so pipelines can load tracking-plan inventory and rules into Iceberg,
Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/segment/` with the standard
  connector layout: `__init__.py` re-exporting `SegmentConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md`.
- **Retrieval model (recorded explicitly in design.md):** Segment's raw
  event firehose is not publicly pullable — the public HTTP API is an
  ingest surface, and exported-event access is destination-side, not a
  public pull API. This connector therefore uses the **Tracking Plan
  retrieval model**: read-only pulls from the Segment Public API
  (`api.segmentapis.com`) for Tracking Plans and their validation rules.
  Alternatives considered (Config API v1beta, Profiles API, event export)
  and why each was rejected are recorded in design.md.
- `SegmentConnector` implements the structural Connector protocol with a
  fixed `tracking_plans` stream plus one caller-declared rules stream per
  bound tracking plan (slack-style `plans={"<stream>": "<plan id>"}`
  bindings, fixed shared rule schema in `schemas.py`):
  - `tracking_plans` — `GET /tracking-plans` with required
    `pagination.count` and opaque `pagination.cursor` paging, projected
    onto declared plan columns (id, name, slug, description, type,
    created/updated timestamps), windowed half-open `[start, end)` on the
    plan's `updatedAt`;
  - `<plan rules streams>` — `GET /tracking-plans/{id}/rules` per bound
    plan, projected onto declared rule columns (plan id, type, key,
    version, canonical-JSON `json_schema`, created/updated/deprecated
    timestamps), windowed half-open on the rule's `updatedAt`.
- Configuration via `BALT_SEGMENT_ACCESS_TOKEN` (constructor argument
  wins) loaded through a `pydantic-settings` `BaseSettings` class;
  `Authorization: Bearer <token>` against `https://api.segmentapis.com`;
  HTTP via the standard library behind an injectable transport seam.
- Deterministic order (`id` for plans; `(type, key, created_at)` for
  rules), whole-window buffering before the first batch, 10,000-row
  batches, and error translation for the API's `errors[]` payload,
  401/403 (missing Protocols prerequisite or read scope), and 429 — with
  no in-process retry.
- Unit tests in `tests/test_segment_connector.py` with a mocked
  transport, covering the five required cases plus cursor-pagination
  termination, the rules-stream binding and unknown-stream errors, window
  filtering, config precedence, and batch flush; plus a
  `SegmentConnector` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/segment` — window-bounded extraction from the Segment
  Public API (Tracking Plan model): window semantics (half-open on
  `updatedAt`), fixed schemas and projection rules, required-count cursor
  pagination, caller-declared plan bindings, access-token configuration,
  zero-row streams, deterministic reruns, and API failure translation.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection rules
  as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport, `pydantic-settings` already
  core), so `[project.optional-dependencies]` is untouched — there is no
  `segment` extra to declare (ADR 0003 is not triggered).
- **Files:** new `src/balt/connectors/segment/` (`__init__.py`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_segment_connector.py`, and the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no optional
  extra is proposed.
