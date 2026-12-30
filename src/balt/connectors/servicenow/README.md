# ServiceNow connector

Extracts the fixed-schema, window-bounded `incident`, `change_request`, and
`sys_user` streams from the ServiceNow Table API into Arrow record batches, so
balt pipelines can load ITSM and platform-user data into Iceberg, Delta, or
flat files.

## Install

No extra required — plain `pip install balt-etl`. The HTTP transport is the
Python standard library (`urllib`) behind an injectable `transport=` seam, so
there is no `balt-etl[servicenow]` extra and no third-party SDK.

## Endpoint and window mapping

Each stream reads the Table API's record-list endpoint:

```
GET https://<instance>/api/now/table/{table}
    ?sysparm_query=sys_created_on>=<floor>^sys_created_on<<ceil>
                    ^ORDERBYsys_created_on^ORDERBYsys_id
    &sysparm_fields=<declared columns>
    &sysparm_display_value=false
    &sysparm_no_count=true
    &sysparm_limit=1000
    &sysparm_offset=<n>
```

Bounds derive solely from the `ExtractWindow` (`start`/`end`, never the wall
clock) and are formatted as plain `yyyy-MM-dd HH:mm:ss` UTC seconds — floored
on the start and ceiled on the end, so the server-side encoded-query
pre-filter can only over-select. The pre-filter only narrows traffic: every
returned record is re-checked client-side against the exact half-open
`[start, end)` interval on `sys_created_on`, which decides membership.
Records with a null/empty `sys_created_on` are excluded (SQL NULL semantics).

**Pagination:** offset-based, restarted at `sysparm_offset=0` on every
extraction and advanced by the requested page size (1,000). Because the
server applies `sysparm_limit` *before* ACL evaluation, a page can be short
while more accessible matches exist — so pagination stops only on an **empty
page**, never on a short one. All windowed rows are sorted by
`(sys_created_on, sys_id)` before batches of 10,000 rows are emitted, so
re-running an unchanged window is byte-identical.

**Read-only:** the connector issues only HTTP `GET` requests against
`/api/now/table/{table}`. It never creates, updates, or deletes a record,
and never retries in-process — the orchestrator re-runs the same window,
which stays idempotent.

## API reference

- [ServiceNow Table API](https://www.servicenow.com/docs/r/australia/api-reference/rest-apis/c_TableAPI.html)
  (`GET /api/now/table/{tableName}`, `sysparm_*` parameters, encoded queries)
- [REST API authentication](https://www.servicenow.com/docs/r/api-reference/rest-api-explorer/c_RESTAPI.html)
  (HTTP basic auth)

## Authentication and configuration

HTTP basic: every request carries
`Authorization: Basic base64(<username>:<password>)`. Credentials come from
constructor arguments or the environment — never hardcoded — and no
credential ever appears in errors.

## Environment variables

Loaded through `ServiceNowSettings` (a `pydantic-settings` `BaseSettings`
class whose field descriptions name each variable); an explicit constructor
argument always wins over the environment, and missing configuration raises
an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_SERVICENOW_INSTANCE` | Instance host (e.g. `acme.service-now.com`); a scheme prefix or trailing slash is stripped, requests always go to `https://<instance>/...` | Yes, unless `instance=` is passed | `ServiceNowConnector(instance=...)` |
| `BALT_SERVICENOW_USERNAME` | Username for HTTP basic authentication | Yes, unless `username=` is passed | `ServiceNowConnector(username=...)` |
| `BALT_SERVICENOW_PASSWORD` | Password for HTTP basic authentication | Yes, unless `password=` is passed | `ServiceNowConnector(password=...)` |

**Read role / ACL requirement:** the calling identity needs read access to
the three tables *and* to every declared field — ServiceNow omits fields the
identity cannot read, and a declared column missing from a page raises
naming the stream and column (never a silent NULL fill). Typically `itil`
plus user-table read access covers the declared columns.

## Streams

All three streams are windowed on the immutable `sys_created_on`
(creation time), derive `event_date` (its UTC date) for partitioning, and
load with `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)` — callers pass
`ExtractWindow(partition_column="event_date")` so window re-extraction
overwrites exactly the touched partitions. Schemas are declared in
`schemas.py`, never introspected from the instance.

### `incident` (table `incident`)

Window field `sys_created_on`; columns: `sys_id`, `number`, `state`,
`priority`, `impact`, `urgency`, `severity`, `category`, `subcategory`,
`short_description`, `description`, `active`, `close_code`, `caller_id`,
`assignment_group`, `assigned_to`, `opened_by`, `opened_at`, `resolved_at`,
`closed_at`, `sys_created_on`, `sys_updated_on`, `event_date`.

### `change_request` (table `change_request`)

Window field `sys_created_on`; columns: `sys_id`, `number`, `state`, `type`,
`risk`, `category`, `approval`, `short_description`, `description`,
`justification`, `close_code`, `assignment_group`, `assigned_to`,
`requested_by`, `closed_at`, `sys_created_on`, `sys_updated_on`,
`event_date`.

### `sys_user` (table `sys_user`)

Window field `sys_created_on`; columns: `sys_id`, `user_name`, `name`,
`email`, `active`, `title`, `department`, `manager`, `sys_created_on`,
`sys_updated_on`, `event_date`.

Reference fields (`caller_id`, `assignment_group`, `assigned_to`,
`opened_by`, `requested_by`, `manager`) arrive as `{"link", "value"}`
objects and are projected onto their `value` string; timestamps parse the
`yyyy-MM-dd HH:mm:ss` UTC database format (empty/null nullable timestamps
emit NULL).

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.servicenow import ServiceNowConnector

connector = ServiceNowConnector()  # or instance=..., username=..., password=...
batches = connector.extract(
    "incident",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  window → query, pagination, projection, batching)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_servicenow_connector.py`.
