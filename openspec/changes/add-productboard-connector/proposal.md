# Proposal

## Why

Productboard is where product teams maintain their item hierarchy and
customer feedback notes, but the workspace contents are not a balt source:
teams must export features and notes manually (the app's CSV exports or
one-off scripts) before balt can load them. This change adds a connector
that extracts window-bounded, fixed-schema streams from the Productboard
REST API v2 so pipelines can load product structure and feedback notes into
Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/productboard/` with the
  standard connector layout: `__init__.py` re-exporting
  `ProductboardConnector`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md` (the fixed-schema SaaS API pattern of the
  buildkite/auth0/cursor connectors — module-level `StreamSpec` constants,
  no caller-declared bindings).
- `ProductboardConnector` implements the structural Connector protocol with
  three fixed streams:
  - `features` — `GET /v2/entities?type[]=feature&type[]=subfeature` paged
    through `links.next` (`pageCursor`), projected onto declared columns
    (`id`, `type`, `created_at`, `updated_at`, and the workspace-configured
    fields as one canonical-JSON `fields` column), windowed half-open
    `[start, end)` on the entity's `updatedAt`;
  - `items` — the same endpoint with `type[]=product&type[]=component` (the
    v2 API has no `/items` resource; "items" maps to the product and
    component entity types — recorded in design.md), same paging,
    projection and window semantics;
  - `notes` — `GET /v2/notes` with server-side `createdFrom`/`createdTo`
    bounds derived only from the window (both inclusive; the client-side
    half-open re-check is authoritative), `pageCursor` paging through
    `links.next`, projected onto declared columns (`id`, `type`,
    `created_at`, `updated_at`, and the note's `fields` as canonical
    JSON), buffered and emitted in ascending `(created_at, id)` order
    because the API returns notes newest-first.
- Configuration via `BALT_PRODUCTBOARD_API_TOKEN` (constructor argument
  wins) loaded through a `pydantic-settings` `BaseSettings` class;
  `Authorization: Bearer <token>` against `https://api.productboard.com/v2`
  (versioning lives in the URL; no `X-Version` header on v2); HTTP via the
  standard library behind an injectable transport seam.
- Unit tests in `tests/test_productboard_connector.py` with a mocked
  transport, covering the five required cases plus inclusive-bound server
  filtering with exact client-side half-open correction, cursor-pagination
  termination, type-scoped entity requests, config precedence, and batch
  flush; plus a `ProductboardConnector` factory registered in `_FACTORIES`
  of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/productboard` — window-bounded extraction from the
  Productboard REST API v2: window semantics (half-open on entity
  `updatedAt`, note `createdAt` with inclusive server bounds), fixed stream
  schemas and projection rules, cursor pagination, token configuration,
  zero-row streams, deterministic reruns, PII-redaction passthrough, and
  API failure translation.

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
  `productboard` extra to declare (ADR 0003 is not triggered).
- **Files:** new `src/balt/connectors/productboard/` (`__init__.py`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_productboard_connector.py`, and the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no optional
  extra is proposed.
