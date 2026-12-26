# Proposal

## Why

Bitly short links and their click performance are a standard marketing-data
source, but balt has no Bitly connector — teams must export group link lists
and click reports to CSV by hand before balt can load them. This change adds
one, starting with the two reads every Bitly reporting workflow needs: the
group's short links and its daily click summary.

## What Changes

- New connector package `src/balt/connectors/bitly/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md`, and `CHANGELOG.md`;
  `__init__.py` exports `BitlyConnector`, implementing the structural
  Connector protocol.
- Two streams:
  - `clicks` — group click counts per day from
    `GET https://api-ssl.bitly.com/v4/groups/{group_guid}/clicks` with
    `unit=day`, `units`, and `unit_reference` derived from the window
    (never wall-clock time — the endpoint defaults `unit_reference` to
    "now", so the connector always sets it explicitly).
  - `links` — the group's short links from
    `GET /v4/groups/{group_guid}/bitlinks`, paginated with the
    `pagination.search_after` token.
- Day-granularity window mapping for `clicks` in the facebook-ads style: an
  inclusive day range over-fetching at most the boundary days, with the exact
  half-open `[start, end)` filter applied client-side to each row's day;
  sub-day window semantics are stated honestly in design.md.
- `links` are windowed on `created_at` with server-side
  `created_after`/`created_before` epoch-second prefilter bounds (derived
  only from the window, with a one-second boundary guard) plus the exact
  client-side `[start, end)` filter.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date`, `partition_by=("event_date",)`, default
  `write_mode="overwrite_partition"`); responses are projected to exactly the
  declared fields.
- Configuration via constructor arguments falling back to
  `BALT_BITLY_ACCESS_TOKEN` and `BALT_BITLY_GROUP_GUID`, loaded through a
  `pydantic-settings` `BaseSettings` class (`BitlySettings`); HTTP via the
  standard library with `Authorization: Bearer`. The access token is obtained
  outside the connector.
- Unit tests in `tests/test_bitly_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus a `_bitly_contract_case` factory registered
  in `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/bitly` — window-bounded extraction of Bitly group click
  summaries and short links as fixed-schema streams, covering window
  semantics (day-granularity mapping for clicks, exact half-open boundaries),
  pagination, projection/schema drift, configuration, deterministic ordering,
  and API error behavior.

### Modified Capabilities

(none — no existing requirement changes; the BALT protocol contract in
SPEC.md is unchanged, the connector is a conforming implementation of the
existing `Connector` protocol and `stream-schema-projection` rules.)

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract (half-open `ExtractWindow`, fixed `StreamSpec` schemas,
  idempotent `overwrite_partition`) exactly as written.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds only
  the connector package and its tests, and no optional extra is needed
  (stdlib HTTP; `pydantic-settings` is already a core dependency).
- **Code:** new files only — `src/balt/connectors/bitly/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_bitly_connector.py`, and a `_bitly_contract_case` factory in
  `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, SPEC.md, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP remains the standard library — no new dependency and no extra.
