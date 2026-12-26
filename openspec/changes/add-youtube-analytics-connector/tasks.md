# Tasks

## 1. Scaffold, configuration, and docs

- [ ] 1.1 Create the folder `src/balt/connectors/youtube_analytics/` with
      the required layout — `__init__.py` (public re-exports only:
      `YouTubeAnalyticsConnector` and the declared `StreamSpec`s),
      `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`:
      `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec`
      constants for `daily` (`day` timestamp us UTC, `views` int64,
      `likes` int64, `estimated_minutes_watched` float64,
      `subscribers_gained` int64, `subscribers_lost` int64, derived
      `event_date`, `partition_by=("event_date",)`, default
      `overwrite_partition`) and `video_daily` (the same columns plus
      `video` string nullable) — verify all five files exist,
      `python -c "from balt.connectors.youtube_analytics import YouTubeAnalyticsConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC timestamps.
- [ ] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`YouTubeAnalyticsSettings`,
      `env_prefix="BALT_YOUTUBE_ANALYTICS_"`: `access_token` ↔
      `BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN` (required), `channel_id` ↔
      `BALT_YOUTUBE_ANALYTICS_CHANNEL_ID` (optional), every field
      description naming its variable) and implement config resolution
      (constructor arguments override the settings, missing token raises
      naming the `BALT_...` variable, `ids` defaults to `channel==MINE`
      and becomes `channel==<id>` when `channel_id` is set), `streams()`,
      and unknown-stream lookup — verify with tests: settings construct
      directly from env, env used when constructor omits, constructor
      overrides env, missing config names the variable, default vs
      configured `ids`, unknown stream lists declared names.
- [ ] 1.3 Write `README.md` documenting the `reports.query` endpoint and
      window mapping (inclusive `startDate`/`endDate` day bounds plus exact
      client-side `[start, end)` filter on `day`; Pacific-time day labels;
      48–72 h data latency and end-date truncation meaning recent windows
      may be empty; sub-day window semantics), authentication
      (`Authorization: Bearer` with a `youtube.readonly`-scoped token
      acquired outside the connector) and every `BALT_YOUTUBE_ANALYTICS_*`
      variable in an `## Environment variables` table (variable, purpose,
      required, constructor override), the `daily` and `video_daily` stream
      schemas with their fixed `dimensions`/`metrics`, a note that this
      connector is distinct from the archived Google Ads connector, an
      `## API reference` section linking
      `https://developers.google.com/youtube/analytics/reference/reports/query`,
      `https://developers.google.com/youtube/analytics/dimensions`, and
      `https://developers.google.com/youtube/analytics/data_model` (verify
      the exact docs URLs resolve), and a usage example showing `extract()`
      called with an `ExtractWindow` — verify the table names each
      environment variable implemented in task 1.2.
- [ ] 1.4 Seed `CHANGELOG.md` with the connector's initial revision entry
      (endpoint, streams, and layout introduced by this change) — verify
      the changelog's first entry describes the `daily` and `video_daily`
      streams.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib` default,
      `transport=` constructor arg) and request construction per design.md
      Decisions 2–4: `GET https://youtubeanalytics.googleapis.com/v2/reports`
      with `ids` from config (default `channel==MINE`),
      `startDate`/`endDate` as the window's GMT dates (inclusive,
      over-fetching at most the boundary days), `dimensions` and `metrics`
      fixed per stream in declared order, `sort=day`, Bearer auth — verify
      with a test asserting the fake transport receives the expected URL
      with window-derived dates (never wall-clock values) and the stream's
      exact `dimensions`/`metrics`.
- [ ] 2.2 Implement `columnHeaders`-driven projection and the exact
      `[start, end)` filter per design.md Decision 5: match headers by name
      to declared columns (declared column missing raises naming stream and
      column before any batch; undeclared headers ignored, never widening),
      zip rows positionally and cast to the declared Arrow types (row
      shorter than the header list raises), parse the `day` label to UTC
      midnight and keep only rows whose midnight is inside the window
      (inclusive `endDate` row dropped when the window ends at that day's
      midnight; fully sub-day window yields zero rows), treat a response
      without `rows` as a valid zero-row result — verify with tests:
      boundary days kept/dropped, added response column leaves the stream
      unchanged, missing declared column raises with zero batches, short
      row raises, omitted `rows` completes with schema equal to
      `spec.schema`.
- [ ] 2.3 Implement ordering and batching: `daily` sorted ascending by
      `day`, `video_daily` ascending by (`day`, `video`), `from_pylist`
      slices of `_BATCH_ROWS = 10_000` — verify with tests: deterministic
      order under shuffled response rows, batching at `_BATCH_ROWS = 2`.

## 3. Error handling

- [ ] 3.1 Raise actionable errors for Google error envelopes (`code`,
      `message`, first inner `error` reason — including 401
      authorization failures), HTTP-level failures (status, endpoint, body
      snippet), and malformed JSON lacking `columnHeaders` — verify with
      tests: each failure mode raises the expected error type and message,
      and zero batches are emitted from a failed response.

## 4. Contract acceptance tests

- [ ] 4.1 Add `tests/test_youtube_analytics_connector.py` with sanitized
      inline JSON fixtures and a fake transport covering the
      populated-window case via
      `assert_connector_contract(YouTubeAnalyticsConnector(...), window)`
      — verify the contract test passes for both streams.
- [ ] 4.2 Cover the empty-window case — verify: zero-row extract completes
      with schema equal to `spec.schema` for each stream (including the
      response-without-`rows` shape).
- [ ] 4.3 Cover idempotent rerun — verify: two extracts of the same window
      emit identical batches in identical order.
- [ ] 4.4 Cover schema drift: an undeclared column added to
      `columnHeaders` leaves the stream unchanged, and a declared column
      missing from the response raises with zero batches emitted — verify
      both drift tests pass.

## 5. Contract gate

- [ ] 5.1 Register a `YouTubeAnalyticsConnector` factory
      (`_youtube_analytics_contract_case`) in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the transport
      seam with populated fakes for both streams — verify the gate collects
      `YouTubeAnalyticsConnector` and its canonical-window contract passes.

## 6. Verification gates

- [ ] 6.1 `ruff check src tests` passes.
- [ ] 6.2 `pyrefly check src tests` passes.
- [ ] 6.3 `pytest -m "not integration"` passes.
