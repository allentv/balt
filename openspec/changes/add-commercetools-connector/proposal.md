# Proposal

## Why

Commerce analytics needs the commercetools platform (products, orders,
customers) loaded into the lakehouse on a schedule, but balt has no
commercetools source: teams export Merchant Center data manually before balt
can load it. This change adds a connector that extracts window-bounded,
fixed-schema streams from the commercetools HTTP APIs so pipelines can load
commerce data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/commercetools/` with the
  standard connector layout: `__init__.py` re-exporting
  `CommercetoolsConnector`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md` (the fixed-schema SaaS API pattern of the
  buildkite/ashby/auth0 connectors — module-level `StreamSpec` constants,
  no caller-declared bindings).
- `CommercetoolsConnector` implements the structural Connector protocol
  with three fixed streams:
  - `products` — `GET /{projectKey}/products` projected onto declared
    product columns;
  - `orders` — `GET /{projectKey}/orders` projected onto declared order
    columns;
  - `customers` — `GET /{projectKey}/customers` projected onto declared
    customer columns.
  All three window half-open `[start, end)` on the immutable `createdAt`
  timestamp: a server-side query predicate narrows each request, every
  record is re-checked against the exact bounds client-side, pages are
  fetched with `limit`/`offset` sorted `(createdAt, id)` under
  `withTotal=false`, the documented 10,000-offset ceiling triggers a
  midpoint window split instead of truncation, and rows are emitted as
  deterministic 10,000-row batches sorted by `(createdAt, id)`.
- Authentication via OAuth 2.0 client credentials
  (`POST https://auth.<region>.commercetools.com/oauth/token` with HTTP
  Basic credentials and `grant_type=client_credentials&scope=manage_project:<projectKey>`),
  configured through `BALT_COMMERCETOOLS_PROJECT_KEY`,
  `BALT_COMMERCETOOLS_REGION`, `BALT_COMMERCETOOLS_CLIENT_ID`,
  `BALT_COMMERCETOOLS_CLIENT_SECRET`, and optional
  `BALT_COMMERCETOOLS_SCOPE` (constructor arguments win); config errors
  name the environment variable and failures raise chained errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). There is **no
  official commercetools Python SDK** (official SDKs are Java, TypeScript,
  PHP, and .NET), and the unofficial `commercetools` PyPI package drags in
  requests/marshmallow/requests-oauthlib — **no third-party SDK, therefore
  no new `balt-etl[commercetools]` extra**; nothing changes in
  `pyproject.toml`.
- Unit tests in `tests/test_commercetools_connector.py` with a mocked
  transport, covering the five required cases plus URL/query construction,
  boundary filtering, pagination and window-split behavior, and the token
  request shape; plus a `CommercetoolsConnector` factory registered in the
  contract gate (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/commercetools` — window-bounded extraction from the
  commercetools platform APIs: window semantics on immutable time fields,
  fixed stream schemas and projection with schema-drift rules, offset
  pagination with the offset-ceiling window split, client-credentials
  configuration, zero-row streams, deterministic reruns, and failure
  translation.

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
  is no `commercetools` extra to declare.
- **Files:** new `src/balt/connectors/commercetools/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_commercetools_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
