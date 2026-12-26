# Jira connector

Extracts fixed-schema, window-bounded streams of Jira Cloud issues into Arrow
record batches, so balt pipelines can land issue history in Iceberg, Delta, or
flat files.

## Endpoint and window mapping

Extraction reads the enhanced JQL search endpoint
`GET /rest/api/3/search/jql` and follows `nextPageToken` until Jira reports no
further page (`maxResults` is sent at the endpoint's documented 5000-issue
cap). The `ExtractWindow` maps directly to the JQL predicate — never to the
wall clock:

```
updated >= "<start>" AND updated < "<end>" ORDER BY updated ASC, key ASC
```

Bounds are half-open `[start, end)`; because JQL datetime literals are
second-precision, each parsed `updated` value is also re-checked against the
window while rows are built, so sub-second bounds stay exact. Ordering is
`updated` ascending with the issue key as tie-breaker, so re-extracting an
unchanged window is deterministic.

## API reference

- [`GET /rest/api/3/search/jql` — Jira Cloud platform REST API v3
  reference](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issue-search#api-rest-api-3-search-jql-get)
- [Machine-readable OpenAPI schema for the REST API
  v3](https://developer.atlassian.com/cloud/jira/platform/swagger-v3.v3.json)

## Authentication and configuration

Requests use Basic auth built from an account email and API token
(`base64(email:api_token)`); Jira Server/Data Center is out of scope (API
tokens are Cloud-specific).

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `JiraSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`JiraSettings()` reads them directly. An explicit constructor argument always
wins over the environment, and a missing value raises an error naming the
variable.

| Variable             | Purpose                                    | Required                            | Constructor override |
| -------------------- | ------------------------------------------ | ----------------------------------- | -------------------- |
| `BALT_JIRA_BASE_URL` | Jira site root, e.g. `https://acme.atlassian.net` | Yes, unless `base_url=` is passed  | `base_url`           |
| `BALT_JIRA_EMAIL`    | Account email used for Basic auth          | Yes, unless `email=` is passed      | `email`              |
| `BALT_JIRA_API_TOKEN`| Jira Cloud API token                       | Yes, unless `api_token=` is passed  | `api_token`          |

## Streams

### `issues`

Fixed schema (never introspected); responses are projected to exactly these
fields, and undeclared response fields are dropped. Declared fields missing
from a successful response raise before any batch is emitted.

| Column       | Type                    | Jira source field          |
| ------------ | ----------------------- | -------------------------- |
| `issue_key`  | `string`                | `key` (primary key)        |
| `summary`    | `string`                | `summary`                  |
| `issue_type` | `string`                | `issuetype.name`           |
| `status`     | `string`                | `status.name`              |
| `priority`   | `string`                | `priority.name`            |
| `assignee`   | `string` (nullable)     | `assignee.displayName`     |
| `reporter`   | `string`                | `reporter.displayName`     |
| `resolution` | `string` (nullable)     | `resolution.name`          |
| `created`    | `timestamp[us, tz=UTC]` | `created`                  |
| `updated`    | `timestamp[us, tz=UTC]` | `updated` (window column)  |
| `event_date` | `date32`                | derived: UTC date of `updated` |

Load shape: `write_mode="overwrite_partition"` keyed on `partition_by=
("event_date",)`, so callers pass `ExtractWindow(partition_column="event_date")`
and window re-extraction overwrites exactly the touched partitions.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.jira import JiraConnector

connector = JiraConnector()  # or base_url=..., email=..., api_token=...
batches = connector.extract(
    "issues",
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
- `connector.py` — implementation (config resolution, transport, window → JQL,
  pagination, projection, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_jira_connector.py`.
