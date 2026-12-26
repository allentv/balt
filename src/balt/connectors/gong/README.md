# Gong connector

Extracts fixed-schema, window-bounded streams of Gong call metadata into
Arrow record batches, so balt pipelines can land conversation history in
Iceberg, Delta, or flat files.

## Endpoint and window mapping

Extraction reads the date-ranged call list endpoint `GET /v2/calls` and
follows `records.cursor` until Gong reports no further page (up to 100 calls
per page). The `ExtractWindow` maps directly to the request parameters —
never to the wall clock:

```
GET {base_url}/v2/calls?fromDateTime=<start>&toDateTime=<end>
```

Bounds are half-open `[start, end)`. The API documents `fromDateTime` as
"started on or after" and `toDateTime` as "started before", but every parsed
`started` value is re-checked against `[start, end)` while rows are built, so
boundary decisions belong to the connector, not the API: a call at exactly
`start` is kept, a call at exactly `end` is dropped, regardless of the API's
boundary handling. Ordering is `started` ascending with `call_id` as
tie-breaker, so re-extracting an unchanged window is deterministic.

Web-conference caveat: for web-conference calls the API narrows the range by
the call's *scheduled* time, not its actual start. A web-conference call
scheduled before `fromDateTime` that actually started inside the window may
therefore not be returned; the connector cannot recover rows the endpoint
never returns. The client-side filter guarantees the opposite direction: no
out-of-window call is ever emitted.

## API reference

- [`GET /v2/calls` — Retrieve call data by date
  range](https://help.gong.io/apidocs/retrieve-call-data-by-date-range-v2calls-2)
- [Gong API overview — authentication, paging, errors, rate
  limits](https://help.gong.io/apidocs/gong-api-overview)

## Authentication and configuration

Requests use Basic auth built from the company API key
(`base64(accessKey:accessKeySecret)`); a tech admin creates the key in Gong
(Admin center > Settings > Ecosystem > API) together with the company base
URL. OAuth token acquisition is out of scope — the connector only consumes
API-key credentials.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `GongSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`GongSettings()` reads them directly. An explicit constructor argument always
wins over the environment, and a missing value raises an error naming the
variable.

| Variable                     | Purpose                                     | Required                              | Constructor override   |
| ---------------------------- | ------------------------------------------- | ------------------------------------- | ---------------------- |
| `BALT_GONG_BASE_URL`         | Company API base URL, e.g. `https://us-12345.api.gong.io` | Yes, unless `base_url=` is passed     | `base_url`             |
| `BALT_GONG_ACCESS_KEY`       | API access key used for Basic auth          | Yes, unless `access_key=` is passed   | `access_key`           |
| `BALT_GONG_ACCESS_KEY_SECRET`| API access key secret used for Basic auth   | Yes, unless `access_key_secret=` is passed | `access_key_secret` |

## Streams

### `calls`

Fixed schema (never introspected); responses are projected to exactly these
fields, and undeclared response fields (Gong may add fields at any time) are
dropped. Declared fields missing from a successful response raise before any
batch is emitted.

| Column            | Type                    | Gong source field |
| ----------------- | ----------------------- | ----------------- |
| `call_id`         | `string`                | `id`              |
| `title`           | `string` (nullable)     | `title`           |
| `started`         | `timestamp[us, tz=UTC]` | `started` (window column) |
| `scheduled`       | `timestamp[us, tz=UTC]` (nullable) | `scheduled` |
| `duration_seconds`| `int64` (nullable)      | `duration`        |
| `primary_user_id` | `string` (nullable)     | `primaryUserId`   |
| `direction`       | `string` (nullable)     | `direction`        |
| `system`          | `string` (nullable)     | `system`           |
| `scope`           | `string` (nullable)     | `scope`            |
| `media`           | `string` (nullable)     | `media`            |
| `language`        | `string` (nullable)     | `language`         |
| `workspace_id`    | `string` (nullable)     | `workspaceId`      |
| `event_date`      | `date32`                | derived: UTC date of `started` |

Load shape: `write_mode="overwrite_partition"` keyed on `partition_by=
("event_date",)`, so callers pass `ExtractWindow(partition_column="event_date")`
and window re-extraction overwrites exactly the touched partitions.

A `404` from `/v2/calls` is the endpoint's documented "No calls match the
request" and completes the extract with zero batches; every other HTTP
failure raises with status, endpoint, and the response's `errors`/
`requestId` context (a `429` reports `Retry-After` without auto-retrying).

## Usage

```python
from balt import ExtractWindow
from balt.connectors.gong import GongConnector

connector = GongConnector()  # or base_url=..., access_key=..., access_key_secret=...
batches = connector.extract(
    "calls",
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
- `connector.py` — implementation (config resolution, transport, window →
  query parameters, pagination, boundary filter, projection, ordering, error
  translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_gong_connector.py`.
