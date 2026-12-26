# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` constants in
`schemas.py`, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config via a `pydantic-settings` `BaseSettings`
class, deterministic ordering, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings, so HTTP comes from the standard library behind an
injectable `transport=` seam.

Endpoint facts verified against Salesforce's docs: the current release is
API **v68.0 (Winter '27)** (Spring '27 / v69.0 is not yet GA on production
orgs as of 2026-12-26), so queries go to
`GET {instance_url}/services/data/v68.0/query?q=<url-encoded SOQL>`;
`dateTime` literals in `WHERE` take the second-precision format
`YYYY-MM-DDThh:mm:ssZ` (no fractional seconds); a synchronous response
returns up to 2,000 records plus `done` and, when more results exist, a
`nextRecordsUrl` query locator to follow until `done: true`; auth is
`Authorization: Bearer <access_token>` against the org's instance URL;
failures come back as HTTP status plus a JSON array of
`{"message": ..., "errorCode": ...}` objects (e.g. `INVALID_SESSION_ID`,
`MALFORMED_QUERY`, `INVALID_TYPE`).

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream per configured sObject, exact half-open
  `[start, end)` record selection on `CreatedDate` or `LastModifiedDate`,
  deterministic ascending order, full query-locator pagination.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- OAuth token acquisition (JWT bearer flow, username/password, web server
  flow) — tokens are supplied externally; only instance URL and token are
  consumed.
- Composite/bulk API (`/services/data/.../composite`, Bulk 2.0), SOSL, or
  relationship/subquery extraction.
- Automatic retry on 429/`REQUEST_LIMIT_EXCEEDED`; sObject metadata
  discovery; record deletion (`queryAll` / `IsDeleted`) extraction.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"records": [...], "done": ..., "nextRecordsUrl": ...}` payloads).
   Alternatives: `requests`/`httpx` — rejected (the core dependency rule
   allows no HTTP libraries); monkeypatching urllib — rejected (brittle).
2. **Stream ↔ sObject binding.** The constructor takes
   `objects={"<stream-name>": "<sObject API name>"}` (e.g.
   `{"accounts": "Account"}`); `streams()` declares one `StreamSpec` per
   entry, and `extract()` resolves the object from that binding (unknown
   stream → error listing configured names, mirroring postgres/Slack).
   Alternative: one stream per object with the name derived from the API
   name — rejected: stream names double as dataset names, so
   human-readable names matter.
3. **Window binding in SOQL with second-precision literals.** The query is
   `SELECT Id, CreatedDate, LastModifiedDate FROM <object> WHERE <date_field>
   >= <floor(start)>Z AND <date_field> < <ceil(end)>Z ORDER BY <date_field>
   ASC, Id ASC`. SOQL `dateTime` literals have no fractional seconds, so
   `start` is floored and `end` is ceiled to whole seconds — this can only
   widen the server-side window — while each record's parsed timestamp is
   re-checked against exact `[start, end)` during batch construction, keeping
   the BALT contract independent of literal precision. Alternative: cast the
   window to whole seconds and accept the drift — rejected: it would emit
   records outside the requested window.
4. **Identifier validation before interpolation.** The object name (and the
   date field, restricted to the `CreatedDate`/`LastModifiedDate` allowlist)
   are interpolated into the SOQL string, so the object name MUST match a
   safe sObject identifier pattern (`^[A-Za-z][A-Za-z0-9_]*(\.[A-Za-z][A-Za-z0-9_]*)?$`
   to allow namespaced custom objects) before any request is issued;
   violations raise naming the value. Alternative: API-side discovery of
   valid sObjects — rejected: adds a second request round-trip and a failure
   mode for a config error detectable locally.
5. **Pagination follows query locators.** Each response's `nextRecordsUrl`
   (an absolute path on the instance) is fetched until `done: true`; pages
   arrive in `ORDER BY` order, so rows stream straight into the row buffer.
   Rows are re-checked against `[start, end)` and emitted in accumulated
   order, batched at 10,000 rows (postgres `_BATCH_ROWS`). Alternative:
   buffering everything then sorting — rejected: the `ORDER BY` already
   yields deterministic order, so buffering would only cost memory.
6. **Spec-driven projection.** The SELECT list is built from declared
   columns (`id`, `created_date`, `last_modified_date`, plus derived
   `event_date`); a 200 payload missing a declared field raises naming the
   stream and field before any batch; undeclared fields (custom fields,
   attributes metadata) are dropped, never read. `event_date` is derived from
   the configured date field so partitioning matches the window key.
7. **Auth and config.** Constructor `instance_url`/`access_token` override
   `BALT_SALESFORCE_INSTANCE_URL`/`BALT_SALESFORCE_ACCESS_TOKEN`; environment
   loading goes through a `pydantic-settings` `BaseSettings` subclass
   (`SalesforceSettings`) whose field descriptions name each variable, so
   settings load directly from the environment; missing value raises naming
   the variable. The README documents that OAuth token acquisition (session
   refresh, JWT bearer flow) happens outside the connector. Alternative:
   embedding a connected-app OAuth flow — rejected: secrets and token refresh
   are an orchestration concern, and the house config pattern is env-sourced
   credentials.
8. **Schema and load shape.** Fixed module-level `StreamSpec` per stream in
   `schemas.py`; `created_date`/`last_modified_date` emitted as
   `timestamp[us, tz="UTC"]` parsed from the API's `...Z` values; derived
   `event_date` (UTC date) as `partition_by=("event_date",)` with the default
   `overwrite_partition` write mode so reruns and backfills are idempotent.
9. **Package layout.** `src/balt/connectors/salesforce/` keeps `__init__.py`
   import-only (re-exports `SalesforceConnector`, the binding dataclass, and
   the `StreamSpec`s). `schemas.py` holds the fixed stream schema,
   `connector.py` holds transport, SOQL construction, locator pagination,
   boundary filtering, and error handling, `README.md` documents the
   endpoint, auth, environment variables, stream-to-object binding, and a
   usage example, and `CHANGELOG.md` tracks connector revisions.

## Risks / Trade-offs

- [Second-precision SOQL literals over-select at the edges] → exact
  client-side `[start, end)` filter (Decisions 3) restores microsecond
  exactness before batches are built.
- [Object renamed or renamed field in the org] → SOQL fails with
  `INVALID_TYPE`/`INVALID_FIELD` surfaced as an actionable error naming the
  message; the fixed schema keeps downstream tables stable.
- [Session token expires mid-extract] → `INVALID_SESSION_ID` raises with the
  error code; refresh is the orchestrator's job (documented in README).
- [Very large windows exceed org query row/time limits] → windows are
  expected to align to UTC days (orchestrator-sliced); `REQUEST_LIMIT_EXCEEDED`
  surfaces as an actionable error rather than a silent truncation.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, version pin, window binding, and locator pagination are
settled above.
