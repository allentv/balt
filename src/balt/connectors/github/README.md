# GitHub connector

Extracts the fixed-schema, window-bounded `issues` stream of one GitHub
repository into Arrow record batches, so balt pipelines can load issue
activity (bug trackers, feature requests, incident follow-ups) into Iceberg,
Delta, or flat files.

## Endpoint and window mapping

The single stream reads:

```
GET https://api.github.com/repos/{owner}/{repo}/issues
    ?state=all&sort=updated&direction=asc
    &since=<window start ISO 8601>
    &per_page=100&page=<n>
```

Bounds come solely from the `ExtractWindow`:

- The window start is sent as `since` in ISO 8601
  (`YYYY-MM-DDTHH:MM:SSZ`); `state=all` and `sort=updated&direction=asc`
  request every issue in ascending `updated_at` order.
- **Exact boundary handling:** because GitHub's `since` wording ("after the
  given time") does not pin inclusiveness, every issue's `updated_at` is
  re-checked client-side against the half-open `[start, end)` interval — an
  issue updated exactly at `start` is kept, exactly at `end` is dropped,
  regardless of what the API returns.
- **Pull request exclusion:** GitHub's issues endpoints return pull requests
  alongside issues; every item carrying a `pull_request` key is dropped, so
  the `issues` stream contains issues only. This is part of the stream
  definition, not schema drift.
- Pages are followed through the `Link: rel="next"` response header until no
  further page exists. Because results arrive in ascending `updated_at`
  order, pagination stops early once a page reaches the window end, so the
  repository's whole issue history is never scanned.
- All in-window issues are buffered, deduplicated by `id`, and emitted
  ordered by `(updated_at, id)` ascending in batches of 10,000 rows, so
  reruns of an unchanged window are deterministic.

## API reference

- [List repository issues](https://docs.github.com/en/rest/issues/issues#list-repository-issues)
  — the endpoint this connector calls (`state`, `sort`, `direction`,
  `since`, `per_page`, `page`, and the `pull_request` caveat).
- [Using pagination in the REST API](https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api)
  — the `Link` header relations (`rel="next"`) the connector follows.
- [GitHub REST API versions](https://docs.github.com/en/rest/about-the-rest-api/api-versions)
  — the `X-GitHub-Api-Version: 2022-11-28` header pinned by every request.
- OpenAPI schema for `api.github.com`:
  <https://raw.githubusercontent.com/github/rest-api-description/main/descriptions/api.github.com/api.github.com.json>

## Authentication

`Authorization: Bearer <personal-access-token>` with
`Accept: application/vnd.github+json` and the pinned
`X-GitHub-Api-Version: 2022-11-28` header. Credentials are never hardcoded:
they come from constructor arguments or the environment. Token acquisition
(PAT creation, OAuth, GitHub Apps) stays outside the connector.

## Environment variables

Loaded through `GitHubSettings` (a `pydantic-settings` `BaseSettings` class
whose field descriptions name each variable); an explicit constructor
argument always wins over the environment, and missing configuration raises
an error naming the variable.

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_GITHUB_TOKEN` | Personal access token sent as `Authorization: Bearer <token>` | Yes, unless `token=` is passed | `GitHubConnector(token=...)` |
| `BALT_GITHUB_REPOSITORY` | Repository to extract, as `owner/repo` | Yes, unless `repository=` is passed | `GitHubConnector(repository=...)` |

## Stream: `issues`

Fixed schema (see `schemas.py`); all timestamps are `timestamp[us, tz="UTC"]`:

| Column | Source | Type |
| --- | --- | --- |
| `id` | `id` | int64 |
| `number` | `number` | int64 |
| `title` | `title` | string |
| `state` | `state` (`open`/`closed`) | string |
| `state_reason` | `state_reason` | string |
| `body` | `body` | string |
| `author_login` | `user.login` (flattened) | string |
| `labels` | `labels[].name` | list<string> |
| `assignees` | `assignees[].login` | list<string> |
| `comments` | `comments` | int64 |
| `created_at` | `created_at` | timestamp[us, UTC] |
| `updated_at` | `updated_at` | timestamp[us, UTC] |
| `closed_at` | `closed_at` | timestamp[us, UTC] |
| `html_url` | `html_url` | string |
| `repository` | derived: the configured `owner/repo` | string |
| `event_date` | derived: UTC date of `updated_at` | date32 |

Responses are projected to exactly these fields — undeclared fields
(`milestone`, `body_html`, …) are dropped; a declared field absent from a
successful response raises before any batch. Loads use the default
`overwrite_partition` write mode keyed on `event_date`.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.github import GitHubConnector

connector = GitHubConnector()  # reads BALT_GITHUB_* from the environment
batches = connector.extract(
    "issues",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` and `StreamSpec` for `issues`
- `connector.py` — implementation (config resolution, transport seam,
  Link pagination and early stop, boundary filtering, projection, ordering,
  error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_github_connector.py`.
