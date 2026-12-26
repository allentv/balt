# Workday connector

Extracts the fixed-schema, window-bounded `workers` stream from a Workday
HCM custom report published through Reports-as-a-Service (RaaS), so balt
pipelines can load worker data into Iceberg, Delta, or flat files.

Install: no extra dependency — plain `pip install balt-etl`. HTTP uses only
the standard library (`urllib`) behind an injectable `transport=` seam, so
there is no `balt-etl[workday]` extra and tests never touch the network.

## Endpoint and window mapping

The single stream reads the tenant's copied report web-service URL in one
request — no pagination (Workday returns the whole report in a single
response; RaaS documents no paging parameters):

```
GET <BALT_WORKDAY_REPORT_URL>&format=json   (format=json appended when the URL lacks it)
```

Bounds come solely from the `ExtractWindow` — never the wall clock — and are
re-checked client-side against the half-open `[start, end)` interval on every
row's `Hire_Date`, so any prompt values baked into the configured URL may
narrow what the report returns but never decide membership: a row at exactly
`start` is emitted, a row at exactly `end` is not. Rows are sorted by
`(Hire_Date, Employee_ID)` before fixed 10,000-row batch slices, so
re-extracting an unchanged report is byte-identical.

## Tenant-side report contract

The report itself is the schema contract — the connector never introspects
the report (no XSD, no metadata calls). Set the tenant side up as follows:

1. Create an **Advanced** custom report on the **Worker** data source with
   the output columns below (use those XML aliases so the JSON keys match
   exactly).
2. **Web Services → Enable as Web Service**, then **Web Services →
   View URLs** and copy the REST URL (this is the value of
   `BALT_WORKDAY_REPORT_URL`; the connector appends `format=json`).
3. Share the report with the Integration System User (ISU) whose credentials
   the connector uses, and give the ISU domain security to run it.
4. No required prompts — either the report has none, or their values are
   already baked into the copied URL. Required prompts without values block
   the request ("You must enter values for required prompts before you can
   access report output").

Required output columns (missing from every row of a response = drift error
naming the stream and column):

| Column | JSON key / XML alias |
| ------ | -------------------- |
| Employee ID | `Employee_ID` |
| Legal first name | `Legal_First_Name` |
| Legal last name | `Legal_Last_Name` |
| Hire date | `Hire_Date` (window column) |
| Worker status | `Worker_Status` |
| Business title | `Business_Title` |

## API reference

- [Reports-as-a-Service (RaaS) concept](https://developer.workday.com/documentation/hto1529968349582/ConceptReportsasaServiceRaaS)
  — enabling reports as web services, JSON output option, GET constraints.
- [Reporting and Analytics Admin Guide](https://doc.workday.com/content/dam/fmdita-outputs/pdfs/admin-guide/en-us/Admin-Guide-Reporting-and-Analytics.pdf)
  — "Concept: Accessing RaaS Output" (URL pattern, prompts, View URLs) and
  "Reference: Reporting Limits".

## Authentication and configuration

Requests carry HTTP Basic auth built from ISU credentials
(`base64(username:password)`) on every GET; the report URL must be an
`https` URL. There is no token exchange — nothing to refresh or expire.

HTTP uses the standard library (`urllib`) behind an injectable `transport=`
seam — no extra dependency, and tests substitute a fake transport instead of
the network.

## Environment variables

Environment loading goes through `WorkdaySettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`WorkdaySettings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error naming
the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_WORKDAY_REPORT_URL` | Full `https` report web-service (RaaS) URL copied from View URLs | Yes, unless `report_url=` is passed | `report_url` |
| `BALT_WORKDAY_USERNAME` | ISU username sent as the HTTP Basic username | Yes, unless `username=` is passed | `username` |
| `BALT_WORKDAY_PASSWORD` | ISU password sent as the HTTP Basic password | Yes, unless `password=` is passed | `password` |

## Stream: `workers`

Fixed schema (see `schemas.py`); all timestamps are
`timestamp[us, tz="UTC"]`:

| Column | Source | Type |
| ------ | ------ | ---- |
| `Employee_ID` | `Employee_ID` | string |
| `Legal_First_Name` | `Legal_First_Name` | string |
| `Legal_Last_Name` | `Legal_Last_Name` | string |
| `Hire_Date` | `Hire_Date` (window column; ISO-8601, date-only at midnight UTC) | timestamp[us, UTC] |
| `Worker_Status` | `Worker_Status` | string |
| `Business_Title` | `Business_Title` | string |
| `event_date` | derived: UTC date of `Hire_Date` | date32 |

Responses are projected to exactly these fields — undeclared report fields
are dropped. A declared column absent from every row of a response raises
before any batch; a column absent from some rows emits NULL (Workday omits
empty values, which matches SQL NULL semantics), and a null or absent
`Hire_Date` excludes the row from every window. Loads use the default
`overwrite_partition` write mode keyed on `event_date`.

Caveat: windows key on hire date, so status or termination changes to
existing workers are not re-extracted; backfill a window covering all hire
history for a full roster.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.workday import WorkdayConnector

connector = WorkdayConnector()  # reads BALT_WORKDAY_REPORT_URL/USERNAME/PASSWORD
batches = connector.extract(
    "workers",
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
  whole-response `Report_Entry` parsing, window filter, projection,
  ordering, error translation)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_workday_connector.py`.
