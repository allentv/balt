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

Endpoint facts verified against Zuora's docs: the Object Query API is
Zuora's recommended query path (Action Query is legacy). For invoices:
`GET /object-query/invoices` supports `filter[]` (operators incl. `GE`/`LT`
on `updateddate`, ISO-8601 datetime values), `sort[]` on a single field
(e.g. `updateddate.ASC`), `invoice.fields[]` projection, and cursor
pagination — `pageSize` 1–99, response `nextPage` token passed back as
`cursor`, absent on the last page. Auth: OAuth2 client-credentials bearer
token from `POST /oauth/token`.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream (`invoices`) windowed on `updatedDate`, exact
  half-open `[start, end)` semantics, deterministic order.
- Contract tests green with HTTP fully mocked (including the token call).

**Non-Goals:**

- Other Zuora objects (invoice items, payments, subscriptions) — the stream
  shape is designed to extend to them later via the same endpoint.
- Data Query / AQUA API, `expand[]` related objects, custom fields.
- Token caching across `extract()` calls; automatic retry on 429/5xx.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   token and query responses). Alternatives: `requests`/`httpx` — rejected
   (the core dependency rule allows no HTTP libraries); monkeypatching
   urllib — rejected (brittle).
2. **Window → filter params, exact match by construction.**
   `filter[]=updateddate.GE:<start-iso>&filter[]=updateddate.LT:<end-iso>`
   derives solely from `ExtractWindow` and is half-open at the API level
   (`GE` inclusive, `LT` exclusive). A client-side re-check on parsed
   `updatedDate` is kept anyway so sub-second window precision (if the tenant
   returns sub-second values) cannot leak boundary rows.
3. **Auth: one token per `extract()` call.** `POST <host>/oauth/token` with
   form-encoded `grant_type=client_credentials&client_id&client_secret`, then
   `Authorization: Bearer <access_token>` on the query. Alternative: a
   cross-call token cache with expiry tracking — rejected for v1: one extra
   request per extract is negligible against pagination, and caching adds
   invalidation state for no behavioral gain.
4. **Ordering and pagination.** `sort[]=updateddate.ASC` with the client-side
   `id` tie-breaker applied when building rows; follow `nextPage` as `cursor`
   until absent, `pageSize=99` (the documented maximum). Rows accumulate into
   10,000-row batches (postgres `_BATCH_ROWS`) and flush at exhaustion.
5. **Spec-driven projection.** `invoice.fields[]` requests exactly the
   declared schema's fields; parsing reads only declared keys (`data[]`).
   A 200 response missing a declared field raises naming the stream and
   field before any batch; undeclared/custom tenant fields are dropped.
   Query strings are built with `urllib.parse.urlencode(..., doseq=True)` so
   repeated `filter[]`/`sort[]`/`fields[]` parameters encode correctly.
6. **Config resolution.** Constructor `client_id`/`client_secret`/`host`
   override `BALT_ZUORA_CLIENT_ID`/`BALT_ZUORA_CLIENT_SECRET`/`BALT_ZUORA_HOST`
   (host default `https://rest.zuora.com`); missing values raise naming the
   variable. Environment loading goes through a `pydantic-settings`
   `BaseSettings` subclass (`ZuoraSettings`, added 2026-12-26) whose field
   descriptions name each variable, so settings load directly from the
   environment.
7. **Errors preserve context.** `HTTPError` → error with status, endpoint,
   and Zuora response reasons from the body; `URLError` → `ConnectionError`;
   bad JSON → `ValueError`; failed token fetch names the auth endpoint. No
   partial batch from a failed page.
8. **Schema and load shape.** Fixed module-level `pa.Schema`; timestamps
   `timestamp[us, tz="UTC"]`, date fields `date32`; derived `event_date`
   (UTC date of `updatedDate`) as `partition_by=("event_date",)` with the
   default `overwrite_partition` write mode.

9. **Package layout.** `src/balt/connectors/zuora/` keeps `__init__.py`
   import-only: it re-exports `ZuoraConnector`, the stream-binding dataclass,
   and the declared `StreamSpec`. `schemas.py` holds the fixed schema,
   `connector.py` holds transport, OAuth token fetch, query construction,
   cursor pagination, and error handling, `README.md` documents the endpoint,
   auth, environment variables, stream, and a usage example, and
   `CHANGELOG.md` tracks connector revisions. Alternative: folding the
   implementation back into `__init__.py` — rejected: the required layout
   separates imports, implementation, and docs.

## Risks / Trade-offs

- [`updateddate` precision/tenant-timezone formatting varies by tenant] →
  filter literals are emitted in ISO-8601 UTC; client-side exact re-filter
  (Decisions 2) makes boundary semantics independent of server rounding.
- [Ties on `updatedDate` across a page boundary could theoretically reorder
  between runs] → server-side single-field sort plus id tie-break at row
  build; residual risk only if Zuora's cursor ordering among equal values is
  unstable — acceptable because `overwrite_partition` makes reruns overwrite
  the same partitions regardless of order.
- [OAuth rate limits or secret rotation mid-extract] → token is fetched once
  per extract; a 401 surfaces with status and endpoint, orchestrator retries.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, auth flow, and window mapping are settled above.
