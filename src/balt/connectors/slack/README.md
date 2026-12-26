# Slack connector

Extracts fixed-schema, window-bounded streams of Slack channel messages into
Arrow record batches, so balt pipelines can load channel history (approvals,
incident timelines, support handoffs) into Iceberg, Delta, or flat files.

## Endpoint

`SlackConnector` reads top-level channel messages from
`GET https://slack.com/api/conversations.history` with the parameters
`channel`, `oldest`, `latest`, `inclusive=true`, `limit`, and `cursor`,
following `response_metadata.next_cursor` pagination until Slack reports no
further cursor. Thread replies and edit/delete events are out of scope.

## Window mapping

The request bounds come straight from the `ExtractWindow`: `oldest=start`,
`latest=end` (formatted as exact Unix-epoch strings with microsecond
precision). Because Slack's boundary flags are inclusive at both ends, every
message's parsed `ts` is re-checked client-side against the half-open interval
`[start, end)` while rows are built: a message at exactly `start` is emitted,
a message at exactly `end` is not. Pages arrive newest-first, so the collected
rows are emitted in ascending `ts` order in batches of 10,000, making reruns
of an unchanged window deterministic.

## Authentication

- Constructor: `SlackConnector(channels=..., token=..., transport=...)`
- Environment: `BALT_SLACK_BOT_TOKEN` — used when the constructor omits
  `token`; a constructor value overrides the environment. Missing
  configuration raises an error naming `BALT_SLACK_BOT_TOKEN`.
- Requests send `Authorization: Bearer <token>`; tokens are never hardcoded.
- Settings class: `SlackSettings` (a `pydantic-settings` `BaseSettings`
  subclass) loads the same configuration directly from the environment;
  every field description names its exact variable.

HTTP uses the standard library by default and accepts an injectable
`transport=` seam (used by the unit tests, so they never touch the network).

## Environment variables

| Variable | Purpose | Required | Constructor override |
| --- | --- | --- | --- |
| `BALT_SLACK_BOT_TOKEN` | Bot token sent as `Authorization: Bearer <token>` on every `conversations.history` request | Yes, unless passed to the constructor | `SlackConnector(..., token=...)` — an explicit constructor value wins over the environment |

`SlackSettings()` reads this table's variables directly from the environment
with no other arguments, and missing configuration raises an error naming the
variable.

## Streams

Streams are declared by the caller, never introspected: each entry of
`channels={"<stream-name>": "<channel-id>"}` binds one stream name to one
Slack channel, and `streams()` returns one fixed `StreamSpec` per entry
(unknown stream names raise, listing the configured ones). The schema —
declared once in `schemas.py` — is:

| Column | Type | Notes |
| --- | --- | --- |
| `ts` | `string` | raw Slack `ts`, kept verbatim for exact round-trips |
| `user` | `string` | required; missing from the response raises |
| `text` | `string` | required; missing from the response raises |
| `thread_ts` | `string` | nullable; NULL when the message has no thread |
| `reply_count` | `int64` | nullable; NULL when the message has no thread |
| `type` | `string` | required; missing from the response raises |
| `channel_id` | `string` | the bound channel id |
| `ts_utc` | `timestamp[us, tz="UTC"]` | `ts` parsed with microsecond precision |
| `event_date` | `date32` | UTC date of `ts_utc`; partition column |

Response fields that are not declared (`blocks`, `attachments`, `metadata`,
...) are dropped. Loads default to `write_mode="overwrite_partition"` keyed on
`event_date`, so windowed reruns and backfills stay idempotent.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.slack import SlackConnector

connector = SlackConnector(
    channels={"approvals": "C0APPROVALS", "incidents": "C0INCIDENTS"},
    token=None,  # or set BALT_SLACK_BOT_TOKEN
)
batches = connector.extract(
    "approvals",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
for batch in batches:
    print(batch.num_rows)
```

## API reference

- [`conversations.history`](https://docs.slack.dev/reference/methods/conversations.history) —
  the Slack Web API method this connector calls, with its request parameters
  (`channel`, `oldest`, `latest`, `inclusive`, `limit`, `cursor`).
- [Slack Web API OpenAPI schema](https://api.slack.com/specs/openapi/v2/slack_web.json) —
  the machine-readable OpenAPI description of the Slack Web API.

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed stream schema and per-stream `StreamSpec` factory
- `connector.py` — implementation (config resolution, request construction,
  cursor pagination, boundary filtering, ordering, batching, error handling)
- `README.md` — this document
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/slack/spec.md`
after the change is archived; unit tests live in `tests/test_slack_connector.py`.
