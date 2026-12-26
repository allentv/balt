# Typeform connector

Extracts fixed-schema, window-bounded streams of Typeform form responses
into Arrow record batches, so balt pipelines can load form submissions (lead
captures, surveys, feedback) into Iceberg, Delta, or flat files.

## Endpoint

`TypeformConnector` reads responses from
`GET https://api.typeform.com/forms/{form_id}/responses` with the parameters
`since`, `until`, `page_size=1000`, `sort=submitted_at,asc`,
`response_type=completed`, and `after`, following
`after=<token of the last received response>` cursors until a page returns
fewer than `page_size` items. Form definitions, webhooks, partial
(`started`) responses, and the advanced-search endpoint are out of scope.

## Window mapping

The request bounds come straight from the `ExtractWindow`: `since` is
`start` floored to the whole second and `until` is `end` ceiled to the whole
second (both formatted as `YYYY-MM-DDTHH:MM:SS` UTC; the widening is always
upward only). Because Typeform's `since`/`until` are **inclusive** at both
ends, every response's parsed `submitted_at` is re-checked client-side
against the exact half-open interval `[start, end)` while rows are built: a
response submitted at exactly `start` is emitted, a response at exactly
`end` is not — so the BALT window contract never depends on API bound
semantics. Pages are collected, deduplicated by `response_id`, and emitted
in ascending (`submitted_at`, `response_id`) order in batches of 10,000,
making reruns of an unchanged window deterministic.

> **Submission lag:** Typeform warns that very recent responses (within
> roughly the last 30 minutes) may not be returned yet, so windows are
> expected to be historical/UTC-day aligned rather than live tails.

## Authentication

- Constructor: `TypeformConnector(forms=..., token=..., transport=...)`
- Environment: `BALT_TYPEFORM_TOKEN` — used when the constructor omits
  `token`; a constructor value overrides the environment. Missing
  configuration raises an error naming `BALT_TYPEFORM_TOKEN`.
- The token is a Typeform **personal access token** or an **OAuth token**,
  acquired outside the connector (Typeform's account/pricing pages and OAuth
  flows); requests send `Authorization: Bearer <token>` and tokens are never
  hardcoded.
- Settings class: `TypeformSettings` (a `pydantic-settings` `BaseSettings`
  subclass) loads the same configuration directly from the environment;
  every field description names its exact variable.

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network).

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_TYPEFORM_TOKEN` | Personal access or OAuth token sent as `Authorization: Bearer <token>` on every `responses` request | Yes, unless passed to the constructor | `TypeformConnector(..., token=...)` — an explicit constructor value wins over the environment |

`TypeformSettings()` reads this table's variables directly from the
environment with no other arguments, and missing configuration raises an
error naming the variable.

## Streams

Streams are declared by the caller, never introspected: each entry of
`forms={"<stream-name>": "<form-id>"}` binds one stream name to one Typeform
form, and `streams()` returns one fixed `StreamSpec` per entry (unknown
stream names raise, listing the configured ones). The schema — declared once
in `schemas.py` — is:

| Column | Type | Notes |
| --- | --- | --- |
| `response_id` | `string` | Typeform response id; dedupe key and ordering tie-breaker |
| `submitted_at` | `timestamp[us, tz="UTC"]` | when the response was submitted; drives the window filter |
| `landed_at` | `timestamp[us, tz="UTC"]` | nullable; NULL when the response omits it |
| `answers_json` | `string` | `answers` as canonical JSON (sorted keys), deterministic across reruns |
| `event_date` | `date32` | UTC date of `submitted_at`; partition column |

Response fields that are not declared (`token`, `metadata`, `hidden`,
`calculated`, `variables`, `landing_id`, ...) are dropped. A required
declared field missing from a successful payload raises before any batch is
emitted; a sparse nullable field (`landed_at`) emits NULL. Loads default to
`write_mode="overwrite_partition"` keyed on `event_date`, so windowed
reruns and backfills stay idempotent.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.typeform import TypeformConnector

connector = TypeformConnector(
    forms={"feedback": "form-abc123", "leads": "form-def456"},
    token=None,  # or set BALT_TYPEFORM_TOKEN
)
batches = connector.extract(
    "feedback",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    print(batch.num_rows)
```

## API reference

- [Retrieve responses](https://developer.typeform.com/developers/responses/reference/retrieve-responses/)
  — the `GET /forms/{form_id}/responses` endpoint this connector calls, with
  its `since`/`until` bounds, `page_size`, `sort`, `response_type`, and
  `after` cursor parameters.
- [Responses walkthroughs](https://developer.typeform.com/developers/responses/walkthroughs/)
  — the official pagination walkthroughs showing cursor paging over the
  responses endpoint.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed stream schema and per-stream `StreamSpec` factory
- `connector.py` — implementation (config resolution, request construction,
  cursor pagination, boundary filtering, dedupe/ordering, batching, error
  handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/typeform/spec.md`
after the change is archived; unit tests live in
`tests/test_typeform_connector.py`.
