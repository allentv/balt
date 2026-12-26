# Zuora Billing connector

Extracts fixed-schema, window-bounded streams of Zuora Billing objects
(invoices first) into Arrow record batches, so balt pipelines can load billing
data into Iceberg, Delta, or flat files.

## Endpoint and window mapping

The connector reads from the Object Query API:

```
GET <host>/object-query/invoices
```

The `ExtractWindow` `[start, end)` maps directly onto the query string:

- `filter[]=updateddate.GE:<start>` — inclusive lower bound,
- `filter[]=updateddate.LT:<end>` — exclusive upper bound,
- `sort[]=updateddate.ASC` — deterministic ascending order (the client applies
  an `id` tie-breaker when building rows),
- `invoice.fields[]` — exactly the fields declared by the stream schema
  (never `SELECT *`; undeclared/custom tenant fields are dropped),
- `pageSize=99` with `nextPage` → `cursor` pagination until the response omits
  `nextPage`.

Bounds come solely from the `ExtractWindow` argument — never the wall clock —
and a client-side re-check of each parsed `updatedDate` keeps the half-open
semantics exact even if the server rounds filter literals.

## API reference

- REST API reference: https://developer.zuora.com/v1-api-reference/api —
  documents the Object Query endpoint (`GET /object-query/invoices`), its
  `filter[]`/`sort[]`/`fields[]` parameters, and cursor pagination.
- Machine-readable OpenAPI schema (JSON):
  https://developer.zuora.com/_bundle/v1-api-reference/api.json

## Authentication

OAuth2 client credentials: one `POST <host>/oauth/token` per `extract()` call
(form-encoded `grant_type=client_credentials`), then `Authorization: Bearer
<access_token>` on the object query.

## Environment variables

Configuration resolves constructor argument first, environment variable second.
`ZuoraSettings()` (a `pydantic-settings` `BaseSettings` class) loads these
directly from the environment, and each field's description names its variable:

| Variable                | Purpose                                                                          | Required                              | Constructor override |
| ----------------------- | -------------------------------------------------------------------------------- | ------------------------------------- | -------------------- |
| `BALT_ZUORA_CLIENT_ID`  | OAuth2 client-credentials client id sent to `POST /oauth/token`                  | Yes — unless `client_id=` is passed   | `client_id`          |
| `BALT_ZUORA_CLIENT_SECRET` | OAuth2 client-credentials client secret sent to `POST /oauth/token`            | Yes — unless `client_secret=` is passed | `client_secret`    |
| `BALT_ZUORA_HOST`       | Base host of the Zuora REST API                                                  | No — defaults to `https://rest.zuora.com` | `host`           |

Missing required configuration raises a `ValueError` naming the variable.
Credentials are never hardcoded.

## Streams

### `invoices`

| Field          | Type                          | Notes                             |
| -------------- | ----------------------------- | --------------------------------- |
| `id`           | `string`                      | primary key                       |
| `invoiceNumber`| `string`                      |                                   |
| `accountId`    | `string`                      |                                   |
| `status`       | `string`                      |                                   |
| `invoiceDate`  | `date32`                      | nullable                          |
| `dueDate`      | `date32`                      | nullable                          |
| `amount`       | `float64`                     |                                   |
| `updatedDate`  | `timestamp[us, tz="UTC"]`     | window column                     |
| `event_date`   | `date32`                      | derived: UTC date of `updatedDate` |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so reruns overwrite the same partitions.

A declared field absent from a successful response raises an error naming the
stream and field before any batch is emitted.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.zuora import ZuoraConnector

connector = ZuoraConnector()  # credentials from BALT_ZUORA_* env vars
batches = connector.extract(
    "invoices",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    ...
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema` / `StreamSpec` declarations
- `connector.py` — implementation (`ZuoraSettings` config resolution, OAuth
  token fetch, query construction, cursor pagination, error translation)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/zuora-billing/spec.md`; unit tests live in
`tests/test_zuora_connector.py`.
