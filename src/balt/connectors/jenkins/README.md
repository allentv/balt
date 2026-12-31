# Jenkins connector

Extracts the `builds` stream — window-bounded Jenkins build history — from
the read-only [remote access
API](https://www.jenkins.io/doc/book/using/remote-access-api) of a Jenkins
controller, so CI build history (deployment frequency, lead time, failure
analysis) lands in the lakehouse without manual exports. Only GET requests
are issued; nothing on the controller is mutated.

## Endpoint and window mapping

Bounds derive from `window.start`/`window.end` only (never the wall clock)
and stay half-open `[start, end)`; every build is re-checked client-side
against them, because Jenkins exposes no server-side time filter:

1. `GET {url}/api/json?tree=jobs[name]` enumerates the controller's
   top-level jobs. The connector's `job_pattern` (constructor argument,
   default `"*"`) selects the matches via `fnmatch.fnmatchcase`, processed
   in ascending name order; a pattern that matches nothing yields an empty
   extraction.
2. Each matched job is read with
   `GET {url}/job/<name>/api/json?tree=allBuilds[number,id,displayName,result,building,timestamp,duration,url,description]{off,off+99}`
   — the newest-first build list paged with tree range specifiers (half-open
   `[off, off+100)`, advancing by 100). `allBuilds` is used rather than
   `builds` because `builds` is capped at the 100 most recent builds and
   would silently truncate deep windows. Scanning skips builds with
   `timestamp >= end`, collects builds with `start <= timestamp < end`, and
   stops at the first build older than the window start (or on a
   short/empty page), so no page older than the window is ever requested.

Build `timestamp` is epoch milliseconds ("when the build is scheduled")
converted to UTC. Folders and multibranch children are **not** visible:
only top-level `jobs[name]` is enumerated — selecting nested jobs is a
follow-up, documented limitation.

## API reference

- Remote access API (tree selection, range specifiers):
  <https://www.jenkins.io/doc/book/using/remote-access-api>
- API tokens: <https://www.jenkins.io/blog/2018/07/02/new-api-token-system>

## Authentication and configuration

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network. Authentication is HTTP Basic with a user's API token:
`Authorization: Basic base64(user:token)`. Per the official docs, GET
requests need no CSRF crumb (and token-authenticated requests are exempt
anyway), so `/crumbIssuer` is never called — extraction is read-only by
construction.

Configuration loads through `JenkinsSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`JenkinsSettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_JENKINS_URL` | Jenkins controller base URL | Yes, unless `url=` is passed | `url` |
| `BALT_JENKINS_USER` | User login sent as HTTP Basic with the token | Yes, unless `user=` is passed | `user` |
| `BALT_JENKINS_TOKEN` | Jenkins API token for HTTP Basic | Yes, unless `token=` is passed | `token` |

`job_pattern` is constructor-only (default `"*"`).

## Streams

### `builds`

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `job` | `string` | enumerated job name |
| `number` | `int64` | `number` |
| `id` | `string` | `id` |
| `display_name` | `string` | `displayName` |
| `result` | `string` | `result` (null while building) |
| `building` | `bool` | `building` |
| `timestamp` | `timestamp[us, tz=UTC]` | `timestamp` (epoch ms) |
| `duration_ms` | `int64` | `duration` (ms) |
| `url` | `string` | `url` |
| `description` | `string` | `description` (often null) |
| `event_date` | `date32` | derived: UTC date of `timestamp` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions. Rows are ordered by job name
ascending, then build number ascending; undeclared response fields
(`_class`, `actions`, …) are dropped, and a declared field absent from a
successful response raises before any batch is emitted.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.jenkins import JenkinsConnector

connector = JenkinsConnector()  # or url=..., user=..., token=...
batches = connector.extract(
    "builds",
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
  window → query, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_jenkins_connector.py`.
