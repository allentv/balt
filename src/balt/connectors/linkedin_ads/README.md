# LinkedIn Ads connector

Extracts daily LinkedIn advertising performance — campaign and creative
metrics from the LinkedIn Marketing API — as two fixed-schema streams
(`campaigns`, `creatives`) so B2B ad performance lands next to the rest of
the marketing data in the lakehouse. URNs are the identity here: names join
downstream.

## Endpoint and window mapping

Both streams read the same Ad Analytics finder:

``GET https://api.linkedin.com/rest/adAnalytics?q=analytics``
with `pivot=CAMPAIGN` (the `campaigns` stream) or `pivot=CREATIVE` (the
`creatives` stream), `timeGranularity=DAILY`,
`accounts=List(<account URN>)`, and an explicit `fields` projection
(`impressions`, `clicks`, `costInLocalCurrency`, `dateRange`, `pivotValues`).

`ExtractWindow` maps to the request and to row selection as follows:

- Bounds derive from `window.start`/`window.end` only — never the wall clock.
- The query's `dateRange` is **inclusive**: it spans
  `date(window.start)` through `date(window.end)`, over-fetching at most one
  boundary day.
- Every returned element is re-checked **client-side**: a row is emitted iff
  its day's UTC midnight lies in the half-open window `[start, end)`. The
  inclusive query bound therefore never leaks into the result — a window
  ending at a day's midnight drops that day, and a sub-day window emits no
  partial-day row.
- The grain is daily: each element carries its own `dateRange`, and the
  connector materializes its start as the `date` (`date32`) column, the
  `partition_by` key of the default `overwrite_partition` write mode.
- Days with no activity produce **no row** — zero-filled rows are never
  synthesized.

Rows are buffered, sorted by (`date`, `pivot_values`) and flushed in
10,000-row batches, so re-extraction of an unchanged window is deterministic.

## No pagination, hard 15,000-element cap

The `adAnalytics` endpoint does not paginate and caps responses at 15,000
elements. The connector issues exactly one request per stream per extract:
if a response reaches the cap it raises an actionable error naming the
stream, the observed count, and the remedy (**shorten the extraction
window**) with **zero batches** — it never silently truncates. Slice wide
windows at the orchestrator.

## Authentication and configuration

HTTP uses the standard library (`urllib`) behind an injectable
`transport=` seam — no extra dependency, and tests substitute a fake
transport instead of the network. Every request carries
`Authorization: Bearer <access_token>`, `LinkedIn-Version`, and
`X-Restli-Protocol-Version: 2.0.0`. The OAuth token is acquired outside the
connector; balt never mints or refreshes it.

## Environment variables

Environment loading goes through `LinkedInAdsSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`LinkedInAdsSettings()` reads them directly. An explicit constructor
argument always wins over the environment, and a missing value raises an
error naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_LINKEDIN_ADS_ACCESS_TOKEN` | OAuth access token sent as `Authorization: Bearer` on every request | Yes, unless `access_token=` is passed | `access_token` |
| `BALT_LINKEDIN_ADS_ACCOUNT_URN` | Sponsored account URN (`urn:li:sponsoredAccount:<id>`) scoping every query via `accounts=List(...)` | Yes, unless `account_urn=` is passed | `account_urn` |
| `BALT_LINKEDIN_ADS_API_VERSION` | Pinned Marketing API version sent as `LinkedIn-Version` (default `202601`) | No (defaults) | `api_version` |

## Streams

Both streams share the same daily row shape (see `schemas.py`):

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `date` | `date32` | `dateRange.start` (UTC day; window partition column) |
| `pivot_values` | `string` | `pivotValues` list joined `,` (the campaign/creative URN) |
| `impressions` | `int64` | `impressions` |
| `clicks` | `int64` | `clicks` |
| `cost_in_local_currency` | `float64` | `costInLocalCurrency` |

- `campaigns` — `pivot=CAMPAIGN`, one row per campaign per active day.
- `creatives` — `pivot=CREATIVE`, one row per creative per active day.

Identity is the URN in `pivot_values`; campaign/creative **names come from
the marketing management endpoints and must be joined downstream by URN**
(this connector never calls name-lookup endpoints). Response fields beyond
the declared schema are dropped, and a declared field missing from a
successful response raises with zero batches (schema drift is never
NULL-filled).

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("date",)`, so re-running a window overwrites exactly the
touched partitions.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.linkedin_ads import LinkedInAdsConnector

connector = LinkedInAdsConnector()  # or access_token=..., account_urn=..., api_version=...
batches = connector.extract(
    "campaigns",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 3, tzinfo=UTC),
        partition_column="date",
    ),
)
for batch in batches:
    print(batch.num_rows)
```

## API reference

- [LinkedIn Ads Reporting
  (Ad Analytics)](https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/ads-reporting)
- [Marketing API
  versioning](https://learn.microsoft.com/en-us/linkedin/marketing/versioning)
  (`LinkedIn-Version` header; the default pin `202601` sunsets 2027-01-15 —
  bump `BALT_LINKEDIN_ADS_API_VERSION` when LinkedIn announces the successor)

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (settings resolution, transport seam,
  window → query, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_linkedin_ads_connector.py`; the contract-gate
factory lives in `tests/contract_cases/linkedin_ads.py`.
