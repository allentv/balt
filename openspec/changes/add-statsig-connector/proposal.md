# Proposal

## Why

Feature gates and dynamic configs are how Statsig customers ship product
behavior, but their configuration and change history live only in the
Console UI. balt has no Statsig source: teams must export gate, config, and
audit data manually before balt can load them. This change adds a connector
that extracts window-bounded, fixed-schema streams from the Statsig Console
API so pipelines can load flag-as-code inventory and console audit data into
Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/statsig/` with the standard
  connector layout: `__init__.py` re-exporting `StatsigConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/auth0/cursor connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `StatsigConnector` implements the structural Connector protocol with
  three fixed streams:
  - `gates` — `GET /console/v1/gates` paged with `limit`/`page`,
    projected onto declared gate columns (id, name, id type, rules and tags
    as canonical JSON, creator/last-modifier fields, version), windowed
    half-open `[start, end)` on the gate's effective change time
    (`lastModifiedTime` when set, otherwise `createdTime`, epoch ms);
  - `configs` — `GET /console/v1/dynamic_configs` with the same paging,
    window and deterministic order, projected onto declared dynamic-config
    columns (including `default_value` as canonical JSON);
  - `audit_logs` — `GET /console/v1/audit_logs` with `startDate`/`endDate`
    (YYYY-MM-DD) derived only from the window, `limit`/`page` paging,
    projected onto declared audit columns, with an exact client-side
    half-open re-check on the entry timestamp reconstructed from `date` +
    `time`.
- Every request carries `STATSIG-API-KEY` (a Console API key) and
  `STATSIG-API-VERSION: 20240601` headers; the key comes from
  `BALT_STATSIG_API_KEY` (constructor argument wins) via a
  `pydantic-settings` `BaseSettings` class; HTTP uses only the standard
  library behind an injectable transport seam.
- All three streams buffer the whole window, sort deterministically (`id`
  for gates/configs, `(event_time, id)` for audit logs) and emit
  10,000-row batches; no in-process retry on 429 — the orchestrator owns
  backoff.
- Unit tests in `tests/test_statsig_connector.py` with a mocked transport,
  covering the five required cases plus effective-change-time windowing,
  date-granular server bounds with exact client-side filtering, page
  termination, config precedence, and batch flush; plus a
  `StatsigConnector` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/statsig` — window-bounded extraction from the Statsig
  Console API: window semantics (half-open on effective change time and
  reconstructed audit timestamps), fixed stream schemas and projection
  rules, page-number pagination, Console-API-key configuration and
  headers, zero-row streams, deterministic reruns, rate-limit and failure
  translation, and schema-drift rules.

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
  `statsig` extra to declare (ADR 0003 is not triggered).
- **Files:** new `src/balt/connectors/statsig/` (`__init__.py`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_statsig_connector.py`, and the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no optional
  extra is proposed.
