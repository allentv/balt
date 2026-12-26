# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec`-plus-binding
dataclasses, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings (dependency rule amended 2026-12-26), so HTTP
still comes from the standard library.

Endpoint facts verified against Slack's docs: `GET
https://slack.com/api/conversations.history` takes `channel`, `oldest`,
`latest`, `inclusive`, `limit`, and `cursor`; messages come back
newest-first with `response_metadata.next_cursor`; API-level failures return
HTTP 200 with `ok: false` and an `error` code; auth is
`Authorization: Bearer xoxb-...`. Message `ts` is a Unix timestamp string with
microsecond precision (`[PHONE].123456`).

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream per configured channel, exact half-open
  `[start, end)` message selection, deterministic ascending order.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Thread replies (`conversations.replies`) and edit/delete events
  (`conversations.history` returns current top-level messages only).
- `users.list`/user profile lookups (message rows carry raw user ids).
- Automatic retry on `rate_limited`/429; channel discovery; legacy RTM APIs.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"ok": true, "messages": [...]}` payloads). Alternatives: `requests`/
   `httpx` — rejected (the core dependency rule allows no HTTP libraries);
   monkeypatching urllib — rejected (brittle).
2. **Stream ↔ channel binding.** The constructor takes
   `channels={"<stream-name>": "<channel-id>"}`; `streams()` declares one
   `StreamSpec` per entry, and `extract()` resolves the channel from that
   binding (unknown stream → error listing configured names, mirroring the
   postgres connector). Alternative: one stream per channel id — rejected:
   stream names double as dataset names, so human-readable names matter.
3. **Exact half-open boundaries.** The request sets `oldest=start`,
   `latest=end`, `inclusive=true`; because Slack's boundary flags are
   inclusive at both ends, every message's parsed `ts` is re-checked against
   `[start, end)` while building rows: `ts == start` is kept, `ts == end` is
   dropped. This keeps the BALT window contract independent of API flag
   semantics.
4. **Ordering requires buffering.** Pages arrive newest-first, so messages of
   the window are collected (with cursors followed until exhausted) and then
   emitted ascending by `ts`, batched at 10,000 rows (postgres
   `_BATCH_ROWS`). Alternative: emit descending — rejected: determinism and
   the spec's stable order would suffer; windowed extracts are bounded, so
   the buffer is acceptable.
5. **Spec-driven projection.** Parse only declared columns (`ts`, `user`,
   `text`, `thread_ts`, `reply_count`, `type`, plus derived `channel_id`,
   `ts_utc`, `event_date`); a 200 `ok: true` payload missing a declared field
   raises naming the stream and field before any batch; undeclared fields
   (attachments, blocks, metadata) are dropped, never read.
6. **Auth and config.** Constructor `token` overrides `BALT_SLACK_BOT_TOKEN`;
   environment loading goes through a `pydantic-settings` `BaseSettings`
   subclass (`SlackSettings`, added 2026-12-26) whose field descriptions name
   each variable, so settings load directly from the environment;
   missing value raises naming the variable. `ok: false` responses raise
   with the Slack `error` code (e.g. `invalid_auth`, `channel_not_found`);
   HTTP-level failures and malformed JSON raise with status/parse context.
7. **Schema and load shape.** Fixed module-level `pa.Schema` per stream;
   `ts` emitted as `timestamp[us, tz="UTC"]` derived from the Slack `ts`
   string (the raw string is kept as `ts_raw` for exact round-trips);
   derived `event_date` (UTC date) as `partition_by=("event_date",)` with
   the default `overwrite_partition` write mode.

8. **Package layout.** `src/balt/connectors/slack/` keeps `__init__.py`
   import-only: it re-exports `SlackConnector`, the stream-binding dataclass,
   and the declared `StreamSpec`s. `schemas.py` holds the fixed stream
   schema, `connector.py` holds transport, cursor pagination, boundary
   filtering, ordering, and error handling, `README.md` documents the
   endpoint, auth, environment variables, stream-to-channel binding, and a
   usage example, and `CHANGELOG.md` tracks connector revisions. Alternative:
   folding the implementation back into `__init__.py` — rejected: the
   required layout separates imports, implementation, and docs.

## Risks / Trade-offs

- [Full-window buffering increases memory on very large windows] → bounded by
  window size (orchestrator slices daily); batches flush at 10,000 rows after
  ordering, never growing beyond the ordered row list.
- [Slack's inclusive/exclusive boundary flags changing] → exact client-side
  filter (Decisions 3) makes the connector's contract independent of them.
- [Bot lacks `channels history` scope or was removed from the channel] →
  `ok: false` with `missing_scope`/`channel_not_found` surfaces as an
  actionable error naming the channel.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, stream binding, and boundary handling are settled above.
