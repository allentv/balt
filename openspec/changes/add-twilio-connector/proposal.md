# Proposal

## Why

Twilio account usage records and message logs are the system of record for
messaging cost and delivery, but balt has no Twilio source — finance and
messaging teams export them from the Twilio console by hand before they can
be loaded and joined with the rest of the warehouse. This change adds one,
covering the two list resources every Twilio reporting workflow reads.

## What Changes

- New connector package `src/balt/connectors/twilio/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md`, and `CHANGELOG.md`;
  `__init__.py` exports `TwilioConnector`, implementing the structural
  Connector protocol.
- Two streams:
  - `usage_records` — `GET /2010-04-01/Accounts/{AccountSid}/Usage/Records/Daily.json`
    (one record per usage category per day) with inclusive GMT
    `StartDate`/`EndDate` bounds derived from the window, and an exact
    client-side half-open `[start, end)` filter on each row's `start_date`
    (day granularity, recorded like the facebook-ads mapping).
  - `messages` — `GET /2010-04-01/Accounts/{AccountSid}/Messages.json` with
    the date filters the Messages resource actually supports
    (`DateSent>=`/`DateSent<=`, day bounds derived from the window) and an
    exact client-side half-open `[start, end)` filter on each row's parsed
    `date_sent`. A recorded, verified fact: Twilio's Messages list exposes
    no `DateCreated` filter (only `DateSent`, `DateSent<`, `DateSent>` per
    Twilio's official OpenAPI spec), so `date_created` is carried as a
    declared column while the window binds to `date_sent` — the discrepancy
    is documented in design.md.
- Both streams paginate with Twilio's `next_page_uri` until it is null;
  a failure on any page aborts with zero batches.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date`, `partition_by=("event_date",)`, default
  `write_mode="overwrite_partition"`); responses are projected to exactly the
  declared fields, with string-encoded prices converted to the declared
  numeric types.
- Configuration via constructor arguments falling back to
  `BALT_TWILIO_ACCOUNT_SID` and `BALT_TWILIO_AUTH_TOKEN`, loaded through a
  `pydantic-settings` `BaseSettings` class (`TwilioSettings`); HTTP via the
  standard library with `Authorization: Basic base64(AccountSid:AuthToken)`.
- Unit tests in `tests/test_twilio_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus a `_twilio_contract_case` factory registered
  in `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/twilio` — window-bounded extraction of Twilio daily usage
  records and message logs as fixed-schema streams, covering window
  semantics (day-granularity mapping for usage records, exact half-open
  boundaries on message timestamps), `next_page_uri` pagination,
  projection/schema drift, configuration, deterministic ordering, Basic-auth
  credential handling, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes; SPEC.md is unchanged, the connector
is a conforming implementation of the existing `Connector` protocol and
`stream-schema-projection` rules.)

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract as written.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds only
  the connector package and its tests, and no optional extra is needed
  (stdlib HTTP; `pydantic-settings` is already a core dependency).
- **Code:** new files only — `src/balt/connectors/twilio/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_twilio_connector.py`, and a `_twilio_contract_case` factory in
  `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, SPEC.md, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP remains the standard library — no new dependency and no extra.
