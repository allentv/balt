# Segment connector

Extracts fixed-schema, window-bounded streams of Tracking Plans and their
validation rules from the Segment Public API into Arrow record batches, so
balt pipelines can load plan inventory and rule definitions into Iceberg,
Delta, or flat files.

## Retrieval model

Segment's raw event firehose is **not publicly pullable**: the Public API
(`api.segmentapis.com`) is an *ingest* surface (server-side destinations send
events **to** Segment), and exported-event access is destination-side (your
warehouse or object store), not a public pull endpoint. This connector
therefore uses the **Tracking Plan retrieval model** — the data Segment
documents for Protocols customers doing programmatic access: read-only pulls
of Tracking Plans (`GET /tracking-plans`) and, per caller-bound plan, their
validation rules (`GET /tracking-plans/{id}/rules`). No writes of any kind.

## Endpoint and window mapping

Neither list endpoint offers a server-side time filter, so requests page
through the full result set and the connector applies the window
client-side: every `tracking_plans` and rules record is kept only when its
`updatedAt` falls in the half-open interval `[window.start, window.end)`.
Bounds derive from `window.start`/`window.end` only — never the wall clock —
and the client-side re-check makes boundary decisions the connector's own: a
record at exactly `start` is kept, a record at exactly `end` is dropped. A
record with a missing or unparsable `updatedAt` is excluded (SQL NULL
semantics), so a record can never appear in a window it does not belong to.

## API reference

- [Segment Public API — overview, auth, errors](https://www.twilio.com/docs/segment/api/public-api)
- [Protocols and Tracking Plans — programmatic access](https://www.twilio.com/docs/segment/protocols/apis-and-extensions)

## Authentication and configuration

Create a **Public API token** in the Segment app (Workspace Owners:
Settings → Access Management → Tokens) with the **Tracking Plan Read-only**
scope. The workspace must have **Protocols enabled** — a token without the
scope or a workspace without Protocols answers 401/403, and the connector's
error names those causes.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency (`pip install balt-etl`, plain; there is no
`balt-etl[segment]` extra), and tests substitute a fake transport instead of
the network. The base URL is the module constant
`https://api.segmentapis.com`.

## Environment variables

Environment loading goes through `SegmentSettings` (a `pydantic-settings`
`BaseSettings` class) whose field description names the variable, so
`SegmentSettings()` reads it directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable                   | Purpose                            | Required                          | Constructor override |
| -------------------------- | ---------------------------------- | --------------------------------- | -------------------- |
| `BALT_SEGMENT_ACCESS_TOKEN`| Public API token, `Authorization: Bearer <token>` | Yes, unless `access_token=` is passed | `access_token` |

## Streams

### `tracking_plans`

Fixed schema (never introspected); responses are projected to exactly these
fields, and undeclared response fields are dropped. A declared column absent
from every record of a fetched page raises before any batch is emitted.

| Column          | Type                    | Segment source field |
| --------------- | ----------------------- | -------------------- |
| `id`            | `string` (primary key)  | `id`                 |
| `name`          | `string` (nullable)     | `name`               |
| `slug`          | `string` (nullable)     | `slug`               |
| `description`   | `string` (nullable)     | `description`        |
| `type`          | `string` (nullable)     | `type` (`ENGAGE`, `LIVE`, …) |
| `created_at`    | `timestamp[us, tz=UTC]` | `createdAt`          |
| `updated_at`    | `timestamp[us, tz=UTC]` | `updatedAt` (window column) |
| `event_date`    | `date32`                | derived: UTC date of `updated_at` |

### Rules streams — `plans={...}` bindings

Rules live under a workspace-specific plan id, so they cannot be declared
statically: each entry of `plans={"<stream>": "<plan id>"}` declares one
rules stream (the slack `channels={...}` shape), and extracting it reads
`GET /tracking-plans/<plan id>/rules`. With no bindings, `streams()`
returns only `tracking_plans`; an unknown stream name raises listing the
declared names.

| Column          | Type                    | Segment source field        |
| --------------- | ----------------------- | --------------------------- |
| `plan_id`       | `string`                | the bound plan id           |
| `type`          | `string` (nullable)     | `type` (`COMMON`, `TRACK`, `PAGE`, …) |
| `key`           | `string` (nullable)     | `key`                       |
| `version`       | `string` (nullable)     | `version`                   |
| `json_schema`   | `string` (nullable)     | `jsonSchema`, serialized as canonical JSON (`sort_keys`, compact) |
| `created_at`    | `timestamp[us, tz=UTC]` | `createdAt`                 |
| `updated_at`    | `timestamp[us, tz=UTC]` | `updatedAt` (window column) |
| `deprecated_at` | `timestamp[us, tz=UTC]` (nullable) | `deprecatedAt`     |
| `event_date`    | `date32`                | derived: UTC date of `updated_at` |

Load shape for both streams: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Rows are emitted in deterministic
order (`id` for plans; `(type, key, created_at)` for rules), so reruns of an
unchanged workspace are identical.

## Pagination and rate limits

Every request carries the required `pagination.count=1000` (the documented
1–1000 range; the maximum keeps large plans to single-digit requests) — on
the first request too — and each subsequent request passes
`data.pagination.next` back verbatim as `pagination.cursor`; cursors are
opaque and never parsed. Paging stops when `next` is absent or a page comes
back empty. The rules endpoint is documented at **200 requests/minute**: the
connector respects it by page size and performs **no in-process retry** — a
429 raises an actionable error (including the response's message) and the
orchestrator owns backoff, since rejected attempts count against Segment's
budget. Other failures raise with status plus the API's `errors[].message`;
connection failures raise a chained `ConnectionError`; wrong-shape bodies
raise naming the endpoint — always with zero batches emitted.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.segment import SegmentConnector

connector = SegmentConnector()  # reads BALT_SEGMENT_ACCESS_TOKEN
# or: SegmentConnector(access_token="...", plans={"feedback_rules": "tp_2f0e5370-…"})
for spec in connector.streams():
    print(spec.name)
batches = connector.extract(
    "tracking_plans",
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
  pagination, boundary filter, projection, ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_segment_connector.py`.
