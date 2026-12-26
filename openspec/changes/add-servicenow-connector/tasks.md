# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/servicenow/` with `__init__.py`
      re-exporting `ServiceNowConnector`, plus `README.md`/`CHANGELOG.md`
      matching the buildkite connector layout — verify the package
      imports (`python -c "from balt.connectors.servicenow import
      ServiceNowConnector"`).
- [ ] 1.2 Declare `INCIDENT_SPEC`, `CHANGE_REQUEST_SPEC`, and
      `SYS_USER_SPEC` in `schemas.py` (module-level frozen `StreamSpec`
      constants, fixed `pa.Schema` with `tz="UTC"` on `sys_created_on` /
      `sys_updated_on` and the stream's nullable event timestamps,
      reference columns as strings, derived `event_date` in
      `partition_by` for all three streams) and verify with tests that
      `ServiceNowConnector().streams()` returns exactly those three
      specs and that a schema violating the UTC/partition rules is
      rejected at construction by `StreamSpec`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and basic authentication:
      `ServiceNowSettings` (`BALT_SERVICENOW_INSTANCE`,
      `BALT_SERVICENOW_USERNAME`, `BALT_SERVICENOW_PASSWORD`),
      constructor-first precedence, instance normalization (strip
      scheme/trailing slash), `Authorization: Basic` header derived once
      per extract and sent on every GET to
      `https://<instance>/api/now/table/{table}` with
      `Accept: application/json`, and chained error translation
      (connection failures → `ConnectionError`, 401 → actionable error
      naming `BALT_SERVICENOW_USERNAME`/`BALT_SERVICENOW_PASSWORD`, 403
      → roles/REST-access-policy hint, other non-2xx → endpoint + status
      + body detail, malformed JSON / non-array `result` → error before
      any batch) — verify with tests: env-only resolution, constructor
      overrides env, missing config names `BALT_SERVICENOW_INSTANCE`
      (and the username/password variables), requests carry the basic
      header and GET-only paths under `/api/now/table/`, 401/503 raise
      with zero batches and no retry, unreachable host preserves the
      original failure.
- [ ] 2.2 Implement the shared windowed paging pipeline per design.md:
      encoded-query pre-filter
      (`sys_created_on>=<floor>^sys_created_on=<ceil>` with bounds
      formatted as plain `yyyy-MM-dd HH:mm:ss` UTC seconds, no trailing
      `Z`) plus `^ORDERBYsys_created_on^ORDERBYsys_id`,
      `sysparm_fields` projection onto declared columns,
      `sysparm_display_value=false`, `sysparm_no_count=true`,
      `sysparm_limit=1000` with `sysparm_offset` restarted at 0 per
      extract and advanced by the page size, stopping only on an empty
      page; exact client-side `[start, end)` re-check; per-page
      declared-column presence check with zero-batch failure; reference
      `{link, value}` normalization; UTC timestamp parsing with
      null-window-time exclusion; final `(sys_created_on, sys_id)` sort
      and 10,000-row batch slices — verify with tests: query-string
      construction for all three streams (bounds, ORDERBY, fields,
      limit/offset/display-value/no-count), boundary records
      kept/dropped, short page followed by more rows still continues,
      empty page terminates, batching at `_BATCH_ROWS = 2`.
- [ ] 2.3 Write `tests/test_servicenow_connector.py` with a canned
      transport covering the five required cases (populated window for
      all three streams via `assert_connector_contract`, empty window
      yielding zero batches with `spec.schema`, idempotent rerun
      producing identical batches, error handling for missing config /
      401 / 503 / malformed JSON body, schema drift: an extra source
      field leaves the stream unchanged and a declared column missing
      from every record raises naming stream/column with zero batches)
      plus pagination termination and auth-header shape — verify
      `pytest tests/test_servicenow_connector.py` passes.

## 3. Contract gate and docs

- [ ] 3.1 Register a `ServiceNowConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, setting the three
      `BALT_SERVICENOW_*` variables and monkeypatching the transport
      seam with a populated fake for all three streams — verify the gate
      collects `ServiceNowConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Expand `src/balt/connectors/servicenow/README.md` (install
      note — no extra required, plain `pip install balt-etl`; the three
      `BALT_SERVICENOW_*` variables; the read-role/ACL requirement for
      the declared fields; the `incident`/`change_request`/`sys_user`
      streams with their window field and declared columns;
      empty-page offset pagination behavior; read-only GET note; usage
      snippet with `ExtractWindow`) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet imports
      names that exist and names the env vars implemented in task 2.1.

## 4. Verification gates

- [ ] 4.1 `ruff check src tests` passes.
- [ ] 4.2 `pyrefly check src tests` passes.
- [ ] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-servicenow-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/servicenow/spec.md` exists afterwards.
