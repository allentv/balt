# Intercom connector

Extracts fixed-schema, window-bounded streams of Intercom conversations into
Arrow record batches, so balt pipelines can land support conversation history
in Iceberg, Delta, or flat files.

## Endpoint and window mapping

Extraction POSTs to the conversation search endpoint
`https://api.intercom.io/conversations/search` and follows
`pages.next.starting_after` cursors until Intercom reports no further page
(`per_page` is sent at the endpoint's documented 150 maximum). The
`ExtractWindow` maps to the search query — never to the wall clock:

```json
{
  "query": {
    "operator": "AND",
    "value": [
      {"field": "updated_at", "operator": ">=", "value": "<floor(start)>"},
      {"field": "updated_at", "operator": "<", "value": "<ceil(end)>"}
    ]
  },
  "sort": {"field": "updated_at", "order": "ascending"},
  "pagination": {"per_page": 150}
}
```

Why search instead of list: `GET /conversations` (list) has no time filter
and no sort parameter, so it cannot bound a window efficiently — every
extraction would page through the whole workspace. The search endpoint exists
precisely for attribute-filtered, sortable, cursor-paginated fetches and is
the correct window surface.

Exact boundary handling: Intercom's date filters are second-granularity, so
the request sends superset bounds (epoch seconds floored for `>= start`,
ceiled for `< end`) and every parsed `updated_at` is then re-checked against
the exact half-open interval `[start, end)` while rows are built — a
conversation at exactly `start` is emitted, one at exactly `end` is not,
independently of the API's boundary semantics. Because results are sorted
`updated_at` ascending, extraction stops as soon as a page's first
conversation reaches the window end instead of paging through the rest of
the workspace.

Ordering is `updated_at` ascending with the conversation `id` as
tie-breaker, with in-run deduplication by `id` for overlapping cursor pages,
so re-extracting an unchanged window emits identical batches (rows buffer
first and flush in batches of 10,000).

## API reference

- [`POST /conversations/search` — Search conversations](https://developers.intercom.com/docs/references/rest-api/api.intercom.io/conversations/searchconversations)
- [Pagination with `starting_after` cursors](https://developers.intercom.com/docs/build-an-integration/learn-more/rest-apis/pagination)
- [Machine-readable OpenAPI schema (v2.19)](https://developers.intercom.com/_bundle/docs/references/@2.19/rest-api/api.intercom.io.yaml)

## Authentication and configuration

Requests authenticate with `Authorization: Bearer <access token>` and pin
`Intercom-Version: 2.19` (the latest version in Intercom's published OpenAPI
bundle), so request/response behavior stays frozen until deliberately
upgraded. The access token comes from the constructor's `token=` argument or
the `BALT_INTERCOM_ACCESS_TOKEN` environment variable and is never hardcoded.

The API host is configurable per workspace region: `https://api.intercom.io`
(default), `https://api.eu.intercom.io` (EU data residency), and
`https://api.au.intercom.io` (AU). HTTP uses the standard library (`urllib`)
behind an injectable `transport=` seam — no extra dependency, and tests
substitute a fake transport instead of the network.

## Environment variables

Environment loading goes through `IntercomSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`IntercomSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing token raises an error naming
the variable.

| Variable                     | Purpose                                              | Required                           | Constructor override |
| ---------------------------- | ---------------------------------------------------- | ---------------------------------- | -------------------- |
| `BALT_INTERCOM_ACCESS_TOKEN` | Intercom access token sent as `Bearer <token>`       | Yes, unless `token=` is passed     | `token`              |
| `BALT_INTERCOM_BASE_URL`     | API base URL; regional hosts for EU/AU workspaces (`https://api.eu.intercom.io`, `https://api.au.intercom.io`) | No (default `https://api.intercom.io`) | `base_url` |

## Streams

### `conversations`

Fixed schema (never introspected); responses are projected to exactly these
fields, and undeclared response fields (`custom_attributes`, `source.body`,
`statistics`, `conversation_rating`, nested contact attributes, ...) are
dropped. A declared field missing from a successful response raises before
any batch is emitted; a declared nullable field absent from some
conversations (such as `title`) emits NULL.

| Column             | Type                     | Intercom source field             |
| ------------------ | ------------------------ | --------------------------------- |
| `id`               | `string`                 | `id`                              |
| `created_at`       | `timestamp[us, tz=UTC]`  | `created_at` (UNIX seconds)       |
| `updated_at`       | `timestamp[us, tz=UTC]`  | `updated_at` (UNIX seconds, window column) |
| `state`            | `string`                 | `state` (`open`/`closed`/`snoozed`) |
| `open`             | `bool`                   | `open`                            |
| `read`             | `bool`                   | `read`                            |
| `priority`         | `string`                 | `priority`                        |
| `title`            | `string` (nullable)      | `title`                           |
| `admin_assignee_id`| `int64` (nullable)       | `admin_assignee_id`               |
| `team_assignee_id` | `int64` (nullable)       | `team_assignee_id`                |
| `source_type`      | `string`                 | `source.type`                     |
| `contact_ids`      | `list<string>` (nullable)| `contacts.contacts[].id`          |
| `waiting_since`    | `timestamp[us, tz=UTC]` (nullable) | `waiting_since` (UNIX seconds) |
| `snoozed_until`    | `timestamp[us, tz=UTC]` (nullable) | `snoozed_until` (UNIX seconds) |
| `event_date`       | `date32`                 | derived: UTC date of `updated_at` |

Load shape: `write_mode="overwrite_partition"` keyed on `partition_by=
("event_date",)`, so callers pass `ExtractWindow(partition_column="event_date")`
and window re-extraction overwrites exactly the touched partitions.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.intercom import IntercomConnector

connector = IntercomConnector()  # or token=..., base_url=...
batches = connector.extract(
    "conversations",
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
  search query, cursor pagination, projection, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_intercom_connector.py`.
