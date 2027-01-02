"""Buildkite source connector: window-bounded streams over the REST API.

Endpoint: ``GET /api/v2/organizations/{org_slug}/builds`` with
``created_from``/``created_to`` carrying the ``ExtractWindow`` bounds as
ISO-8601, ``per_page``/``page`` pagination, and ``Link: rel="next"``
response headers.

Authentication: ``Authorization: Bearer <api-token>``. The token and the
organization slug come from constructor arguments (``api_token``,
``org_slug``) falling back to the ``BALT_BUILDKITE_API_TOKEN`` and
``BALT_BUILDKITE_ORG_SLUG`` environment variables; nothing is hardcoded.

HTTP uses only the standard library (core stays pyarrow-only) behind an
injectable ``transport=`` seam. The API rejects pages deeper than
``page × per_page > 1000``; when that budget is hit, the query window is
split at its midpoint and each half is re-queried from page 1, so every build
in the window is still emitted exactly once, in order. Each build's
``created_at`` is re-checked against the half-open ``[start, end)`` interval
client-side, independently of the API's boundary inclusiveness.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

import pyarrow as pa
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.buildkite.schemas import BUILDS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "BuildkiteAPIError",
    "BuildkiteConnector",
    "BuildkiteStream",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_BUILDKITE_"
_TOKEN_ENV = _ENV_PREFIX + "API_TOKEN"
_ORG_ENV = _ENV_PREFIX + "ORG_SLUG"
_BASE_URL = "https://api.buildkite.com/api/v2"
_PER_PAGE = 100
_DEEP_PAGE_BUDGET = 1_000  # the API rejects pages where page * per_page > 1000
_MAX_SPLIT_DEPTH = 32
_BATCH_ROWS = 10_000
_DEEP_PAGE_MESSAGE = "listing builds this deep"

#: Declared column -> source path within one build object (nested keys are
#: flattened, e.g. ``("creator", "email")`` -> ``creator.email``).
_SOURCE_PATHS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("id", ("id",)),
    ("number", ("number",)),
    ("state", ("state",)),
    ("message", ("message",)),
    ("web_url", ("web_url",)),
    ("branch", ("branch",)),
    ("sha", ("sha",)),
    ("created_at", ("created_at",)),
    ("started_at", ("started_at",)),
    ("finished_at", ("finished_at",)),
    ("pipeline.slug", ("pipeline", "slug")),
    ("creator.name", ("creator", "name")),
    ("creator.email", ("creator", "email")),
)
_PATHS_BY_COLUMN = dict(_SOURCE_PATHS)
_TIMESTAMP_COLUMNS = frozenset({"created_at", "started_at", "finished_at"})


class BuildkiteSettings(BaseSettings):
    """Environment-backed configuration for the Buildkite connector.

    Loads directly from the ``BALT_BUILDKITE_*`` environment variables with no
    arguments; each field description names its exact variable so IDEs surface
    the settings. The connector lets explicit constructor arguments win over
    these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    api_token: str | None = Field(
        default=None,
        description=(
            "Buildkite API token sent as `Authorization: Bearer <token>`; loaded "
            f"from the {_TOKEN_ENV} environment variable."
        ),
    )
    org_slug: str | None = Field(
        default=None,
        description=(
            "Buildkite organization slug in /api/v2/organizations/{org_slug}/builds; "
            f"loaded from the {_ORG_ENV} environment variable."
        ),
    )


class BuildkiteAPIError(Exception):
    """A non-2xx Buildkite response; carries status, endpoint, and body snippet."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """Raw response surfaced by a transport: body plus the ``Link`` header."""

    body: bytes
    link: str | None = None


#: Seam for HTTP: takes ``(url, headers)`` and returns the raw response.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


@dataclass(frozen=True, slots=True)
class BuildkiteStream:
    """Binds the declared stream spec to an organization slug (``None`` -> env)."""

    spec: StreamSpec
    org_slug: str | None = None


class BuildkiteConnector:
    """Extract the fixed-schema ``builds`` stream from Buildkite.

    Configuration resolves constructor-first (``api_token``, ``org_slug``)
    with a fallback to the ``BALT_BUILDKITE_*`` environment variables;
    missing values raise naming the variable. ``transport=`` swaps the
    default stdlib HTTP implementation for a canned-response fake in tests.
    """

    name = "buildkite"

    def __init__(
        self,
        api_token: str | None = None,
        org_slug: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_token = api_token
        self._transport = transport if transport is not None else _stdlib_transport
        self._streams = (BuildkiteStream(spec=BUILDS_SPEC, org_slug=org_slug),)
        self._by_name = {definition.spec.name: definition for definition in self._streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        settings = BuildkiteSettings()
        token = self._api_token if self._api_token is not None else settings.api_token
        if not token:
            raise ValueError(
                f"no Buildkite API token: pass api_token=... to the constructor or set {_TOKEN_ENV}"
            )
        org = definition.org_slug if definition.org_slug is not None else settings.org_slug
        if not org:
            raise ValueError(
                f"no Buildkite organization slug: pass org_slug=... to the constructor "
                f"or set {_ORG_ENV}"
            )
        spec = definition.spec
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(spec, org, headers, start, end, depth=0)
        rows.sort(key=lambda row: (row["created_at"], row["id"]))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> BuildkiteStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _fetch_window(
        self,
        spec: StreamSpec,
        org: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Page through one time range, splitting it if the deep-page budget is hit."""
        rows: list[dict[str, Any]] = []
        page = 1
        url = _page_url(org, start, end, page)
        while True:
            if page * _PER_PAGE > _DEEP_PAGE_BUDGET:
                return self._split_window(spec, org, headers, start, end, depth=depth)
            try:
                response = self._transport(url, headers)
            except urllib.error.HTTPError as exc:
                body = _error_body(exc)
                if _DEEP_PAGE_MESSAGE in body.lower():
                    return self._split_window(spec, org, headers, start, end, depth=depth)
                raise _api_error(exc, url, body) from exc
            except urllib.error.URLError as exc:
                raise ConnectionError(f"Buildkite request to {url} failed: {exc.reason}") from exc
            builds, page_rows = _parse_page(spec, response.body, url, start, end)
            rows.extend(page_rows)
            next_url = _link_next(response.link)
            if next_url is None and len(builds) < _PER_PAGE:
                return rows
            page += 1
            url = next_url if next_url is not None else _page_url(org, start, end, page)

    def _split_window(
        self,
        spec: StreamSpec,
        org: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Recover from the deep-page limit: split the range, re-query halves from page 1.

        Sub-windows are half-open and client-side filtering is exact, so each
        build lands in exactly one half; results merge in ``created_at`` order
        (both halves are sorted globally in ``extract``).
        """
        if depth >= _MAX_SPLIT_DEPTH:
            raise BuildkiteAPIError(
                f"Buildkite deep-page limit hit at split depth {depth} for organization "
                f"{org!r}; window {start.isoformat()}..{end.isoformat()} holds more builds "
                "than can be fetched even after repeated time splits"
            )
        mid = start + (end - start) / 2
        if mid <= start or mid >= end:
            raise BuildkiteAPIError(
                f"Buildkite deep-page limit hit for a window too small to split: "
                f"{start.isoformat()}..{end.isoformat()}"
            )
        left = self._fetch_window(spec, org, headers, start, mid, depth=depth + 1)
        right = self._fetch_window(spec, org, headers, mid, end, depth=depth + 1)
        return left + right


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: stdlib ``urllib``; HTTP/URL errors propagate to the caller."""
    request = urllib.request.Request(url, headers=dict(headers))
    with urllib.request.urlopen(request) as response:
        body = response.read()
        link = response.headers.get("Link")
    return TransportResponse(body=body, link=link)


def _page_url(org: str, start: datetime, end: datetime, page: int) -> str:
    query = urllib.parse.urlencode(
        {
            "created_from": start.isoformat(),
            "created_to": end.isoformat(),
            "per_page": str(_PER_PAGE),
            "page": str(page),
        }
    )
    quoted_org = urllib.parse.quote(org, safe="")
    return f"{_BASE_URL}/organizations/{quoted_org}/builds?{query}"


def _link_next(link: str | None) -> str | None:
    """Extract the ``rel="next"`` target from a ``Link`` response header."""
    if not link:
        return None
    for item in link.split(","):
        parts = [part.strip() for part in item.split(";")]
        if len(parts) < 2 or not parts[0].startswith("<") or not parts[0].endswith(">"):
            continue
        if any(part.startswith("rel=") and "next" in part for part in parts[1:]):
            return parts[0][1:-1]
    return None


def _parse_page(
    spec: StreamSpec,
    body: bytes,
    url: str,
    start: datetime,
    end: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Decode one page: return ``(raw builds, projected rows inside [start, end))``."""
    builds = _decode_builds(body, url)
    _require_declared_fields(spec, builds, url)
    rows: list[dict[str, Any]] = []
    for build in builds:
        created = _parse_timestamp(spec, build, "created_at", url)
        if created is None or not (start <= created < end):
            continue  # exact half-open filtering, independent of API inclusiveness
        rows.append(_project(spec, build, url, created))
    return builds, rows


def _decode_builds(body: bytes, url: str) -> list[dict[str, Any]]:
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Buildkite API response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(data, list):
        raise ValueError(
            f"Buildkite API response for {url} is not a JSON array of builds "
            f"(got {type(data).__name__})"
        )
    builds: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError(
                f"Buildkite API response for {url} contains a non-object build entry "
                f"({type(item).__name__})"
            )
        builds.append(cast(dict[str, Any], item))
    return builds


def _dig(build: Mapping[str, Any], path: tuple[str, ...]) -> tuple[Any, bool]:
    """Walk a nested path; return ``(value, present)``.

    A null intermediate (e.g. ``"creator": null``) is present with a null
    value; a missing key is absent.
    """
    node: Any = build
    for key in path:
        if node is None:
            return None, True
        if not isinstance(node, Mapping) or key not in node:
            return None, False
        node = node[key]
    return node, True


def _require_declared_fields(spec: StreamSpec, builds: list[dict[str, Any]], url: str) -> None:
    """Raise before any batch if a declared field is absent from every build of a page."""
    if not builds:
        return
    for column, path in _SOURCE_PATHS:
        if not any(_dig(build, path)[1] for build in builds):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} missing from "
                f"Buildkite response for {url}"
            )


def _parse_timestamp(
    spec: StreamSpec, build: Mapping[str, Any], column: str, url: str
) -> datetime | None:
    value, present = _dig(build, _PATHS_BY_COLUMN[column])
    if not present:
        raise ValueError(
            f"stream {spec.name!r}: declared field {column!r} missing from "
            f"Buildkite response for {url}"
        )
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} must be an ISO-8601 string, "
            f"got {type(value).__name__}"
        )
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: field {column!r} is not a valid ISO-8601 "
            f"timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _project(
    spec: StreamSpec, build: Mapping[str, Any], url: str, created: datetime
) -> dict[str, Any]:
    """Project one build onto exactly the declared columns (undeclared fields dropped)."""
    row: dict[str, Any] = {}
    for column, path in _SOURCE_PATHS:
        if column in _TIMESTAMP_COLUMNS:
            row[column] = created if column == "created_at" else _parse_timestamp(
                spec, build, column, url
            )
            continue
        value, _present = _dig(build, path)
        row[column] = None if value is None else str(value)
    row["event_date"] = created.date()  # derived UTC partition column
    return row


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _error_body(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        return ""
    return raw.decode("utf-8", errors="replace")


def _api_error(exc: urllib.error.HTTPError, url: str, body: str) -> BuildkiteAPIError:
    snippet = body.strip()[:200]
    detail = f": {snippet}" if snippet else ""
    if exc.code in (401, 403):
        return BuildkiteAPIError(
            f"Buildkite authentication failed (status {exc.code}) for {url}{detail}"
        )
    return BuildkiteAPIError(
        f"Buildkite API request failed (status {exc.code}) for {url}{detail}"
    )
