# HiBob connector

Extracts fixed-schema, window-bounded streams of HiBob ("Bob") time-off
request changes into Arrow record batches, so balt pipelines can load HR
change history into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads from Bob's public REST API in a single, unpaginated
response:

```
GET {base_url}/timeoff/requests/changes
```

The `ExtractWindow` `[start, end)` maps onto the query string:

- `since=<start>` — window start, ISO 8601 derived solely from `window.start`
  (never the wall clock),
- `to=<end>` — window end, derived solely from `window.end`,
- `includePending=true` — include changes on requests still in pending status
  (the documented default `false` would silently drop them).

Exact boundary handling: the API does not document whether `since`/`to` are
inclusive, so the connector re-checks every returned change's parsed
`createdOn` against `[start, end)` client-side — a change at exactly `start`
is emitted, a change at exactly `end` is not.

Timestamps: Bob's documented `createdOn` values arrive without a UTC offset;
the connector treats naive values as UTC (and honors an offset when the API
sends one). The request's `timeZone` field is the business time zone of the
time off, not the write time, and is only carried through as data.

Range limit: Bob rejects `since`/`to` ranges wider than six months. The
connector validates the window against that 6-month limit before sending any
request and raises an error naming the limit, so long backfills simply run as
multiple windows.

## API reference

- Get time off requests changes:
  https://apidocs.hibob.com/reference/get_timeoff-requests-changes —
  documents `since`/`to`/`includePending`, the change payload, and the
  6-month range limit.
- Authorization: https://apidocs.hibob.com/reference/authorization —
  service-user HTTP Basic credentials.

## Authentication

HTTP Basic with a Bob API service user (created under Integrations → API
service users):

```
Authorization: Basic base64(serviceUserId:serviceToken)
```

The service user's permissions determine which employees' changes appear;
401 responses raise an actionable error naming the status and response
context. Credentials are never hardcoded.

## Environment variables

Configuration resolves constructor argument first, environment variable second.
`HiBobSettings()` (a `pydantic-settings` `BaseSettings` class) loads these
directly from the environment, and each field's description names its variable:

| Variable                      | Purpose                                                       | Required                                | Constructor override |
| ----------------------------- | ------------------------------------------------------------- | --------------------------------------- | -------------------- |
| `BALT_HIBOB_SERVICE_USER_ID`  | Bob API service-user id, first half of the Basic credentials   | Yes — unless `service_user_id=` is passed | `service_user_id`   |
| `BALT_HIBOB_SERVICE_TOKEN`    | Bob API service-user token, second half of the Basic credentials | Yes — unless `service_token=` is passed | `service_token`     |
| `BALT_HIBOB_BASE_URL`         | Base URL of the HiBob REST API                                 | No — defaults to `https://api.hibob.com/v1` | `base_url`        |

Missing required configuration raises a `ValueError` naming the variable.

## Streams

### `time_off_changes`

One change per row, from `GET /timeoff/requests/changes`:

| Field                | Type                      | Notes                                          |
| -------------------- | ------------------------- | ---------------------------------------------- |
| `change_type`        | `string`                  | `Created`, `Canceled`, `Deleted`, `Pending`    |
| `request_id`         | `int64`                   | backend id of the request at change time       |
| `change_reason`      | `string`                  | nullable at record level                       |
| `employee_id`        | `string`                  |                                                |
| `employee_name`      | `string`                  | from `employeeDisplayName`                     |
| `employee_email`     | `string`                  |                                                |
| `policy_type`        | `string`                  | from `policyTypeDisplayName`                   |
| `request_type`       | `string`                  | the request's `type`                           |
| `duration_unit`      | `string`                  | `days` or `hours`                              |
| `total_duration`     | `float64`                 |                                                |
| `total_cost`         | `float64`                 | balance deduction for the whole request        |
| `start_date`         | `date32`                  | time off first day                             |
| `end_date`           | `date32`                  | time off last day                              |
| `time_zone`          | `string`                  | the request's business time zone               |
| `visibility`         | `string`                  |                                                |
| `created_on`         | `timestamp[us, tz="UTC"]` | window column; naive values treated as UTC     |
| `original_request_id`| `int64`                   | nullable; first request in the change history  |
| `previous_request_id`| `int64`                   | nullable; request this one replaced             |
| `event_date`         | `date32`                  | derived: UTC date of `created_on`              |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so reruns overwrite the same partitions.

Projection is spec-driven: undeclared response fields (such as the nested
`durations` array) are dropped and never read; a declared field absent from a
successful response raises an error naming the stream and field before any
batch is emitted. Changes are emitted ordered by `created_on` ascending with
`request_id` and `change_type` as tie-breakers, batched at 10,000 rows.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.hibob import HiBobConnector

connector = HiBobConnector()  # credentials from BALT_HIBOB_* env vars
batches = connector.extract(
    "time_off_changes",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`HiBobSettings` config resolution, window
  derivation, boundary filtering, ordering, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/hibob/spec.md`; unit tests live in
`tests/test_hibob_connector.py`.
