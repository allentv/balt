# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The archived
`slack`/`buildkite` changes establish the HTTP SaaS house pattern — fixed
`StreamSpec` constants in `schemas.py`, `pydantic-settings` env config,
stdlib `urllib` behind an injectable `transport=` seam, cursor pagination,
client-side half-open filtering — and the in-flight `kafka` change
establishes the verified-facts citation style followed below. Zoom is a
plain REST API behind OAuth bearer auth: no SDK is warranted, so the
connector stays dependency-free.

API facts verified against official sources:

- **Server-to-server OAuth**: request an access token by POSTing to
  `https://zoom.us/oauth/token` with Basic auth (client id:client secret)
  and `grant_type=account_credentials&account_id=…`; the token expires in
  **3600 seconds**, has **no refresh token**, and is then used as
  `Authorization: Bearer <token>`
  (https://developers.zoom.us/docs/integrations/oauth/).
- **List users** — `GET /users` returns `users[]` with `id`, `email`,
  `first_name`, `last_name`, `type` (integer plan type), `status`
  (`active`/`inactive`/`pending`/`locked`), `created_at` (date-time),
  `last_login_time` (date-time, three-day buffer), `timezone`, `dept`, plus
  `next_page_token` pagination
  (https://developers.zoom.us/docs/api/users.md).
- **List meetings** — `GET /users/{userId}/meetings` returns meeting
  objects with `id`, `created_at` (date-time), `topic`, `agenda`,
  `duration`, `start_time`, `type`, `join_url`, `host_id`, `timezone`,
  paginated by `next_page_token`, `page_size` default 30 **maximum 300**;
  with the default `type=scheduled` it lists "all valid previous
  (unexpired) meetings, live meetings, and upcoming scheduled meetings" —
  **instant meetings are not returned**
  (https://developers.zoom.us/docs/api/meetings/).
- **List recordings** — `GET /users/{userId}/recordings` supports
  date-only `from`/`to` (yyyy-mm-dd UTC, **maximum range one month**;
  defaults to today/tomorrow when omitted), returns `meetings[]` each with
  meeting context (`uuid`, `id`, `host_id`, `topic`, `start_time`,
  `duration`) and a `recording_files[]` array whose `Recording` objects
  carry `recording_start` (date-time, required), `recording_end`,
  `file_type` (required), `recording_type`, `file_size`, `status`,
  `play_url`, `download_url`, `id` (absent for `CC`/`TB` file types), and
  `meeting_id` — paginated by `next_page_token`
  (https://developers.zoom.us/docs/api/meetings/; schema cross-check:
  https://raw.githubusercontent.com/APIs-guru/openapi-directory/main/APIs/zoom.us/2.0.0/openapi.yaml).
- **Pagination** — repeat the request with identical query parameters plus
  `next_page_token` until the token comes back empty; tokens expire after
  15 minutes (https://developers.zoom.us/docs/api/pagination/).
- Alternatives considered: Zoom's deprecated 1.0 APIs, a third-party
  Zoom SDK client, `requests` as a dependency.

## Goals / Non-Goals

**Goals:**

- A `ZoomConnector` with `name = "zoom"` and three fixed streams —
  `users`, `meetings`, `recordings` — declared as module-level `StreamSpec`
  constants in `schemas.py`, behaviorally isomorphic to the
  slack/buildkite connectors' obligations (same error wording shape, same
  zero-batch drift guarantee).
- Half-open window extraction driven entirely by `ExtractWindow`,
  deterministic across reruns, with date-range pre-slicing for the
  recordings endpoint and no new dependencies.
- Tests green with HTTP mocked against sanitized fixtures (no Zoom
  account required).

**Non-Goals:**

- No token minting or refresh: the server-to-server OAuth dance (client id,
  client secret, account id, hourly expiry) belongs to the operator's
  secret management; the connector consumes a ready bearer token.
- No webinar, report, dashboard, participant, chat, or recording-download
  endpoints in this change — users, meeting definitions, and cloud
  recording metadata only.
- No inactive/pending user enumeration (Decision 4) and no per-user
  `user_id` bindings — streams are account-level, fixed-schema.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 9.

## Decisions

1. **Package layout follows the postgres fixed-schema pattern**: a new
   `src/balt/connectors/zoom/` folder with `__init__.py` re-exporting
   `ZoomConnector` and the three spec constants (`ZOOM_USERS_SPEC`,
   `ZOOM_MEETINGS_SPEC`, `ZOOM_RECORDINGS_SPEC`), plus `schemas.py`,
   `connector.py`, `README.md`, `CHANGELOG.md`. Zoom's API returns the
   same object shapes in every account, so schemas are declared
   schema-as-code (AGENTS.md: declare, never infer) and validated by
   `StreamSpec` at construction, exactly like slack and buildkite. The
   contract gate discovers `ZoomConnector` structurally.
2. **HTTP via the standard library behind an injectable `transport=`
   seam — no optional extra.** One round-trip per call: build the URL with
   `urllib.parse.urlencode`, send `Authorization: Bearer <token>`, parse
   the JSON body; non-2xx statuses and connection failures are translated
   by the connector (buildkite/github pattern). No Zoom SDK exists as a
   mainstream Python client, plain REST needs none, and the core dependency
   rule keeps HTTP on stdlib — so `pyproject.toml` gains nothing for this
   change. Rejected: `requests` (a core-dep violation for one endpoint
   family), a third-party Zoom wrapper (opaque pagination/error behavior),
   OAuth 1.0/legacy 1.0 APIs (deprecated).
3. **Auth: `ZoomSettings` (`pydantic-settings`) + constructor override.**
   `access_token` constructor argument → `BALT_ZOOM_ACCESS_TOKEN`; missing
   both raises an error naming `BALT_ZOOM_ACCESS_TOKEN` when `extract()`
   runs (buildkite/slack precedent). The connector sends the token as a
   bearer and never logs it. Token *minting* is deliberately out: the
   server-to-server flow requires client id/secret/account id and yields a
   one-hour token with no refresh — rotating it is an ops concern (cron,
   secret store), and inlining the flow would put OAuth client secrets in
   connector config. A token that expires mid-extract surfaces as a 401
   with the endpoint and Zoom's error message, actionable enough for the
   operator to rotate and rerun.
4. **Streams and enumeration.**
   - `users`: `GET /users` with `page_size=300`, following
     `next_page_token`; windowed on `created_at`.
   - `meetings`: enumerate active users first (the same `GET /users`
     walk), then `GET /users/{id}/meetings?type=scheduled` per user with
     `page_size=300` and token pagination; windowed on the meeting's
     `created_at`. The `type=scheduled` scope means instant meetings are
     not returned by the API (verified above) — recorded as a stream
     limitation, not a connector bug.
   - `recordings`: enumerate active users, then
     `GET /users/{id}/recordings` per user with `from`/`to` derived from
     the window (Decision 5), `page_size=300`, token pagination;
     **one row per recording file**: each `recording_files[]` entry
     flattened with its parent meeting context (`uuid`, `meeting_id`,
     `host_id`, `topic`, `start_time`, `duration` plus the file's
     `recording_start`, `recording_end`, `recording_type`, `file_type`,
     `file_size`, `status`, `play_url`, `download_url`); windowed on
     `recording_start`.
   - User enumeration queries `status=active` (the endpoint's default
     filter): inactive/pending users' meetings and recordings are out of
     scope for this change (recorded assumption + follow-up).
5. **Windowing: client-side half-open everywhere, date pre-slicing for
   recordings.** Bounds come only from `window` — never wall-clock. The
   `users` and `meetings` endpoints have no creation-time filter, so rows
   are filtered client-side on `created_at ∈ [start, end)`. The
   recordings endpoint filters by date only, with a maximum range of one
   month per request and inclusive-looking day boundaries, so the
   connector slices the window into non-overlapping yyyy-mm-day ranges —
   `from` = first covered day, `to` = last covered day, next range starts
   the following day — each derived from the window dates alone and never
   exceeding one month, then enforces the exact half-open boundary
   client-side regardless of how the API treats `from`/`to` endpoints.
   Rows are deduplicated by their identity `(recording_start, uuid,
   recording_type, file_type)` (Decision 7), so even an endpoint that
   treats the range inclusively on both ends cannot duplicate output. A
   missing or unparseable required timestamp raises naming stream and
   record identity with zero batches.
6. **Pagination covers every page.** Every endpoint's `next_page_token` is
   followed until it comes back empty, with `page_size=300` (the documented
   maximum for these endpoints) and all other query parameters repeated
   identically; the 15-minute token expiry is irrelevant inside a single
   extract.
7. **Two-phase extract: collect, validate, then emit.** `extract()` is a
   plain function, not a generator: phase 1 performs the paginated fetches
   (and date slicing / user enumeration as the stream requires), parsing
   ISO-8601 timestamps (`Z`/offset forms) into tz-aware UTC `datetime`s
   and collecting row dicts; phase 2 validates that every row carries all
   declared columns that the endpoint returns (slack-style): a declared
   field absent from **every** row of a successful non-empty extraction
   raises naming stream and field with **zero batches**, while a field
   absent for individual records — e.g. `agenda`, `recording_end` on a
   still-processing file — emits `NULL` (record-level sparsity is not
   drift). Phase 3 deduplicates recording rows, sorts per Decision 8, and
   returns an iterator of `pa.RecordBatch.from_pylist(rows,
   schema=spec.schema)` slices of `_BATCH_ROWS = 10_000`. Because nothing
   is yielded before phases 1–2 finish, a failed page emits zero batches
   even if the caller never iterates the result. Config/import errors
   raise eagerly when `extract()` is called; unknown stream names list the
   three declared streams.
8. **Deterministic order per stream.** Rows are sorted by a total order
   derived from the source: `users` by `(created_at, id)`; `meetings` by
   `(created_at, user_id, id)`; `recordings` by
   `(recording_start, uuid, recording_type, file_type)` — the identity
   tuple also serves as the sort tie-breaker, so an unchanged account
   yields byte-identical batches on rerun (the idempotency contract;
   reconciliation on change happens downstream via `overwrite_partition`).
9. **Independent duplicate, by house precedent.** No shared base class, no
   shared helpers, no cross-imports between `balt.connectors.zoom` and any
   other connector package (postgres/redshift and slack/buildkite
   precedent). The protocol is structural; window semantics come from
   `src/balt/contracts.py` unchanged.
10. **Tests mock HTTP at one seam.** `tests/test_zoom_connector.py`
    monkeypatches the module-level transport with a fake serving canned
    status/body pairs keyed by URL, recording every request (URL, headers).
    The five mandated cases run through `assert_connector_contract`; extras
    cover pagination across `next_page_token` pages at `page_size=300`,
    recordings date-chunking for windows wider than one month (chunk
    boundaries derived from the window, exact client-side boundary
    filtering, dedupe of an over-covered recording), multi-user
    enumeration, half-open boundary records, historical windows independent
    of current time, missing required timestamp raising with zero batches,
    drift (extra response fields never widen; declared field absent from
    every record raises with zero batches; per-record sparsity → `NULL`),
    deterministic sort orders, config precedence and env-var naming, 401
    and malformed-payload errors, bearer header presence, and batching at
    `_BATCH_ROWS = 2`. The contract gate registers a `_zoom_contract_case`
    factory in `_FACTORIES` of `tests/test_connector_contract_gate.py`,
    monkeypatching the same seam.

## Risks / Trade-offs

- **Per-user enumeration is O(users) round-trips** for `meetings` and
  `recordings`, and each recording date chunk is another request per user.
  Accepted — the API is per-user by design; `page_size=300` bounds the
  user walk, and boto3-style retries are not needed because failures are
  actionable rather than silent.
- **`type=scheduled` excludes instant meetings** and the endpoint returns
  only unexpired definitions — a historical `meetings` window can
  therefore be empty even though meetings happened. Recorded as an API
  scope limitation surfaced in the README; the alternative
  (`previous_meetings`) caps at six months and still excludes instant
  meetings, so no choice is complete.
- **`created_at` on users is documented as "the date and time when this
  user's latest login type was created"** — an odd Zoom semantic. It is
  still stable (does not move on later logins), which is what windowing
  and idempotency need; `last_login_time` (three-day buffer) is exposed as
  an informational column only and never used for windowing.
- **Token expiry mid-extract** (server-to-server tokens live one hour):
  a long extract over a huge account can hit a 401 partway; phase 1
  collects before emitting, so the run fails cleanly with zero batches and
  the operator rotates the token and reruns — consistent with the
  failure-at-the-boundary posture of every other connector.
- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee and deterministic sort — the same trade-off every
  fixed-schema connector in the tree accepts, bounded by the orchestrator's
  window slicing.
- **No live Zoom integration test**: same seam as every other connector —
  the contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory and archives the change — no `pyproject.toml` edit
is needed at all. Recorded follow-ups (not in this change): inactive/pending
user enumeration, webinars as a fourth stream, and optional operator-side
token minting behind an extra if demand appears.
