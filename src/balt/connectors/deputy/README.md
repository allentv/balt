# Deputy connector

Extracts fixed-schema, window-bounded workforce streams — `employees`,
`timesheets`, and `leave` — from a Deputy install's Resource API into Arrow
record batches, so balt pipelines can load rostering and time data into
Iceberg, Delta, or flat files.

## Endpoint and window mapping

Each stream reads:

```
POST {base_url}/api/v1/resource/{Employee|Timesheet|Leave}/QUERY
```

Deputy documents the Resource API method as "always POST even if you are only
retrieving data out". Every QUERY body carries:

- `search` — a server-side pre-filter on `Created` widened by one day before
  the window's start date and two days past its end date (date-granular
  `ge`/`lt` bounds, e.g. `{"field": "Created", "data": "2025-12-31",
  "type": "ge"}`), so the server-side set is always a superset;
- `sort` — `{"Id": "asc"}` for deterministic ordering;
- `start` / `max` — offset pagination with `max = 500`.

Bounds derive solely from `ExtractWindow` (never the wall clock). Every
returned record is re-checked client-side against the exact half-open
`[start, end)` interval on the parsed UTC instant of `Created` — that check is
authoritative — and records with a null `Created` are excluded. The window
keys on `Created` (immutable) rather than shift dates or `Modified`, which
move when a manager edits a record, so reruns never drift; the trade-off is
that later edits to a record do not re-emit it.

## API reference

- [Getting started with the Deputy API](https://developer.deputy.com/docs/getting-started-with-the-deputy-api)
  (per-install base URLs)
- [Getting data — Resource API](https://developer.deputy.com/docs/getting-data-resources-api)
  (QUERY method, pagination)
- [Resource API objects](https://developer.deputy.com/docs/resource-api-objects)
  (QUERY payload shape, the 500-record response cap)
- Per-stream field lists: [Employee](https://developer.deputy.com/docs/employee),
  [Timesheet](https://developer.deputy.com/docs/timesheet),
  [Leave](https://developer.deputy.com/docs/leave)

## Authentication and configuration

Authentication uses the install's **permanent API token**, created once at
`https://<install>/exec/devapp/oauth_clients` via the *Get an Access Token*
button (Deputy offers no OAuth `client_credentials` grant — the documented
flows require an interactive redirect). Every request carries
`Authorization: Bearer <token>`; a 401/403 response raises an actionable error
naming the endpoint and status (usual causes: revoked or wrong-install token,
or an endpoint the install's plan does not permit — the `Employee` QUERY
endpoint requires Deputy Premium/Enterprise).

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `DeputySettings` (a `pydantic-settings`
`BaseSettings` class whose field descriptions name each variable), so
`DeputySettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing or empty value raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_DEPUTY_BASE_URL` | Deputy install base URL, e.g. `https://acme.au.deputy.com` | Yes, unless `base_url=` is passed | `DeputyConnector(base_url=...)` |
| `BALT_DEPUTY_TOKEN` | Permanent API token sent as `Authorization: Bearer <token>` | Yes, unless `token=` is passed | `DeputyConnector(token=...)` |

## Streams

All three streams window on `Created`, are declared in `schemas.py` (never
introspected from the install), and derive `event_date` — the UTC date of
`Created` — as their partition column. All timestamps are
`timestamp[us, tz="UTC"]`.

### `employees` (Resource object `Employee`)

| Column | Type | Source |
| ------ | ---- | ------ |
| `id` | int64 | `Id` |
| `company` | int64 | `Company` |
| `first_name` | string | `FirstName` |
| `last_name` | string | `LastName` |
| `display_name` | string | `DisplayName` |
| `active` | bool | `Active` |
| `start_date` | date32 | `StartDate` |
| `termination_date` | date32 | `TerminationDate` |
| `role` | int64 | `Role` |
| `user` | int64 | `User` |
| `creator` | int64 | `Creator` |
| `created` | timestamp[us, UTC] | `Created` (window field) |
| `modified` | timestamp[us, UTC] | `Modified` |
| `event_date` | date32 | derived: UTC date of `created` |

### `timesheets` (Resource object `Timesheet`)

| Column | Type | Source |
| ------ | ---- | ------ |
| `id` | int64 | `Id` |
| `employee` | int64 | `Employee` |
| `date` | date32 | `Date` |
| `start_time` | timestamp[us, UTC] | `StartTime` (Unix integer) |
| `end_time` | timestamp[us, UTC] | `EndTime` (Unix integer) |
| `mealbreak` | string | `Mealbreak` (verbatim Deputy value or null) |
| `total_time` | float64 | `TotalTime` |
| `cost` | float64 | `Cost` |
| `roster` | int64 | `Roster` |
| `operational_unit` | int64 | `OperationalUnit` |
| `is_in_progress` | bool | `IsInProgress` |
| `is_leave` | bool | `IsLeave` |
| `leave_id` | int64 | `LeaveId` |
| `time_approved` | bool | `TimeApproved` |
| `pay_rule_approved` | bool | `PayRuleApproved` |
| `discarded` | bool | `Discarded` |
| `validation_flag` | int64 | `ValidationFlag` |
| `creator` | int64 | `Creator` |
| `created` | timestamp[us, UTC] | `Created` (window field) |
| `modified` | timestamp[us, UTC] | `Modified` |
| `event_date` | date32 | derived: UTC date of `created` |

### `leave` (Resource object `Leave`)

| Column | Type | Source |
| ------ | ---- | ------ |
| `id` | int64 | `Id` |
| `employee` | int64 | `Employee` |
| `employee_history` | int64 | `EmployeeHistory` |
| `company` | int64 | `Company` |
| `leave_rule` | int64 | `LeaveRule` |
| `date_start` | date32 | `DateStart` |
| `date_end` | date32 | `DateEnd` |
| `days` | float64 | `Days` |
| `approver_time` | int64 | `ApproverTime` |
| `approver_pay` | int64 | `ApproverPay` |
| `comment` | string | `Comment` |
| `status` | int64 | `Status` (0–5) |
| `approval_comment` | string | `ApprovalComment` |
| `total_hours` | float64 | `TotalHours` |
| `external_id` | int64 | `ExternalID` |
| `creator` | int64 | `Creator` |
| `created` | timestamp[us, UTC] | `Created` (window field) |
| `modified` | timestamp[us, UTC] | `Modified` |
| `event_date` | date32 | derived: UTC date of `created` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

Schema drift follows the house rules: undeclared source fields (including
`_DPMetaData`) are dropped; a declared column absent from every record of a
fetched page raises naming the stream and column **before any batch is
emitted**; a column missing from only some records emits NULL.

## Pagination and determinism

The Resource API caps every response at 500 records (documented, not
configurable), so the connector pages with `start`/`max` offsets sorted by
`Id` ascending: each request advances `start` by the number of records
returned, and a short page (fewer than 500) ends the scan. The whole window is
fetched before the first batch is yielded — a failed page can never emit
partial results — then rows sort by `(Created, Id)` and emit in 10,000-row
batches, so re-extracting an unchanged window produces identical batches.

## Read-only posture

The connector issues only `POST /api/v1/resource/<Object>/QUERY` reads. It
never calls `BULK`, `DELETE`, resource create/update endpoints, or
`/supervise/*`. HTTP failures raise with endpoint and status; 429 responses
surface the rate-limit headers without any in-process retry — the orchestrator
re-runs the same window, which stays idempotent.

## Usage

```python
from datetime import UTC, datetime

from balt.contracts import ExtractWindow
from balt.connectors.deputy import DeputyConnector

connector = DeputyConnector()  # or base_url=..., token=...
batches = connector.extract(
    "timesheets",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, transport seam,
  QUERY pagination, window filtering, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_deputy_connector.py`.
