"""Confluence Cloud source connector: window-bounded wiki streams over CQL search and the spaces directory.

Extracts three fixed streams from two endpoints:

- ``pages`` and ``blogposts`` from ``GET /wiki/rest/api/search`` (CQL
  ``type = page`` / ``type = blogpost``), paged through the body's
  ``_links.next`` cursor URL (offsets are deprecated; Atlassian instructs
  clients to follow the returned links);
- ``spaces`` from ``GET /wiki/api/v2/spaces`` at the documented ``limit=250``
  maximum, also paged via body ``_links.next``.

Requests are Basic-auth (``base64(email:api_token)``) against the site in
``BALT_CONFLUENCE_BASE_URL``, using ``BALT_CONFLUENCE_EMAIL`` and
``BALT_CONFLUENCE_API_TOKEN``; each setting is also a constructor argument
that overrides the environment. Environment values load through the
``ConfluenceSettings`` class (``pydantic-settings``), whose field descriptions
name the exact variables. HTTP comes from the standard library behind an
injectable ``transport=`` seam, so core stays pyarrow-only and tests never
touch the network.

The window maps to a CQL ``lastmodified`` range that is a deliberate ±24 h
superset of ``[start, end)`` (CQL DATE literals are minute-precision and
interpreted in the site's configured timezone), built purely from the
``ExtractWindow`` — never the wall clock. Every parsed timestamp is then
re-checked against the exact half-open UTC interval while rows are built,
which is what makes the emitted window exact. The spaces listing exposes no
server-side date predicate, so it pages the whole directory and applies the
same authoritative check on ``createdAt``.

Projection is spec-driven: undeclared response fields are dropped, a declared
field missing from every row of a response page raises naming the stream and
column before any batch is emitted (phase 1 materializes the whole window,
phase 2 sorts it into the total order ``(last_modified, content_id)`` /
``(created_at, space_id)`` and emits ``_BATCH_ROWS``-sized batches), so
re-extracting an unchanged window is byte-identical.
"""

import base64
import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.confluence.schemas import (
    BLOGPOSTS_SPEC,
    PAGES_SPEC,
    SPACES_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["ConfluenceConnector", "ConfluenceSettings", "ConfluenceStream", "Transport"]

_SEARCH_PATH = "/wiki/rest/api/search"
_SPACES_PATH = "/wiki/api/v2/spaces"
_BASE_URL_ENV = "BALT_CONFLUENCE_BASE_URL"
_EMAIL_ENV = "BALT_CONFLUENCE_EMAIL"
_API_TOKEN_ENV = "BALT_CONFLUENCE_API_TOKEN"
# Documented default 25, no documented maximum on this endpoint; completeness
# depends on ``_links.next``, not on the requested size.
_SEARCH_PAGE_SIZE = 100
# Documented maximum for ``GET /wiki/api/v2/spaces``.
_SPACES_PAGE_SIZE = 250
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
# CQL literals are minute-precision and site-timezone relative (any offset
# within ±14 h), so the server-side range is widened by a whole day on each
# side — over-fetch, never under-fetch — before the exact client-side check.
_CQL_MARGIN = timedelta(hours=24)


class ConfluenceSettings(BaseSettings):
    """Environment configuration for the Confluence connector, loadable via ``ConfluenceSettings()``.

    Every field description names its ``BALT_CONFLUENCE_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``ConfluenceConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_CONFLUENCE_")

    base_url: str = Field(
        description=(
            "Confluence site root URL, e.g. https://acme.atlassian.net "
            "(environment variable: BALT_CONFLUENCE_BASE_URL)."
        )
    )
    email: str = Field(
        description=(
            "Atlassian account email used for Basic authentication "
            "(environment variable: BALT_CONFLUENCE_EMAIL)."
        )
    )
    api_token: str = Field(
        description=(
            "Atlassian Cloud API token used for Basic authentication "
            "(environment variable: BALT_CONFLUENCE_API_TOKEN)."
        )
    )


_ENV_VARS = {
    "base_url": _BASE_URL_ENV,
    "email": _EMAIL_ENV,
    "api_token": _API_TOKEN_ENV,
}

#: One synchronous HTTP call: ``(url, headers) -> (status, body)``.
Transport = Callable[[str, dict[str, str]], tuple[int, str]]

_MISSING = object()


@dataclass(frozen=True, slots=True)
class ConfluenceStream:
    """Binds a declared stream schema to its Confluence projection.

    ``field_map`` maps each schema column (except the derived ``event_date``)
    to the dotted path it is read from inside one response row. ``time_field``
    is the column the window filters and orders on; ``id_field`` is the
    immutable id used as the total-order tie-breaker; ``cql_type`` is the CQL
    ``type`` value for the search endpoint, or ``None`` for the spaces
    directory, which has no CQL pre-filter.
    """

    spec: StreamSpec
    field_map: dict[str, str]
    time_field: str
    id_field: str
    cql_type: str | None


_CONTENT_FIELD_MAP: dict[str, str] = {
    "content_id": "content.id",
    "title": "title",
    "content_type": "content.type",
    "status": "content.status",
    "space_key": "space.key",
    "space_name": "space.name",
    "page_url": "url",
    "last_modified": "lastModified",
}

_SPACES_FIELD_MAP: dict[str, str] = {
    "space_id": "id",
    "space_key": "key",
    "name": "name",
    "space_type": "type",
    "status": "status",
    "created_at": "createdAt",
}

_STREAMS: tuple[ConfluenceStream, ...] = (
    ConfluenceStream(
        spec=PAGES_SPEC,
        field_map=_CONTENT_FIELD_MAP,
        time_field="last_modified",
        id_field="content_id",
        cql_type="page",
    ),
    ConfluenceStream(
        spec=BLOGPOSTS_SPEC,
        field_map=_CONTENT_FIELD_MAP,
        time_field="last_modified",
        id_field="content_id",
        cql_type="blogpost",
    ),
    ConfluenceStream(
        spec=SPACES_SPEC,
        field_map=_SPACES_FIELD_MAP,
        time_field="created_at",
        id_field="space_id",
        cql_type=None,
    ),
)
_BY_NAME: dict[str, ConfluenceStream] = {stream.spec.name: stream for stream in _STREAMS}


class ConfluenceConnector:
    """Extract window-bounded streams from Confluence Cloud.

    Three fixed streams (``pages``, ``blogposts``, ``spaces``) are declared up
    front from their ``StreamSpec``s. Configuration comes from
    ``base_url``/``email``/``api_token`` falling back to the
    ``BALT_CONFLUENCE_*`` environment variables; ``transport`` swaps the
    stdlib HTTP call for a test double.
    """

    name = "confluence"

    def __init__(
        self,
        base_url: str | None = None,
        email: str | None = None,
        api_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._base_url = base_url
        self._email = email
        self._api_token = api_token
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        base_url, email, api_token = self._config()
        credentials = base64.b64encode(f"{email}:{api_token}".encode()).decode("ascii")
        headers = {"Authorization": f"Basic {credentials}", "Accept": "application/json"}
        return self._extract(definition, base_url.rstrip("/"), headers, window)

    def _resolve(self, stream: str) -> ConfluenceStream:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("base_url", self._base_url),
                ("email", self._email),
                ("api_token", self._api_token),
            )
            if value is not None
        }
        try:
            settings = ConfluenceSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.email, settings.api_token

    def _extract(
        self,
        definition: ConfluenceStream,
        root: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        # Phase 1: fetch, project, window-filter, and validate the whole
        # window — nothing is yielded yet, so any drift or API error raises
        # with zero batches emitted.
        if definition.cql_type is not None:
            endpoint = root + _SEARCH_PATH
            params = {
                "cql": _window_cql(definition.cql_type, window),
                "limit": str(_SEARCH_PAGE_SIZE),
            }
            url = f"{endpoint}?{urllib.parse.urlencode(params)}"
        else:
            endpoint = root + _SPACES_PATH
            url = f"{endpoint}?limit={_SPACES_PAGE_SIZE}"
        rows: list[dict[str, Any]] = []
        while url is not None:
            payload = self._fetch(url, headers, endpoint)
            rows.extend(_page_rows(definition, payload, window))
            next_link = _next_link(payload)
            url = _resolve_next(root, next_link) if next_link else None

        # Phase 2: total order, then deterministic batches.
        rows.sort(key=lambda row: (row[definition.time_field], row[definition.id_field]))
        spec = definition.spec
        for start in range(0, len(rows), _BATCH_ROWS):
            yield pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)

    def _fetch(self, url: str, headers: dict[str, str], endpoint: str) -> dict[str, Any]:
        try:
            status, body = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"confluence request to {endpoint} failed: {exc}") from exc
        if status in (401, 403):
            raise PermissionError(
                f"confluence authentication failed: HTTP {status} from {endpoint}; "
                f"check {_EMAIL_ENV} and {_API_TOKEN_ENV}"
            )
        if not 200 <= status < 300:
            snippet = " ".join(body.split())[:200]
            raise RuntimeError(
                f"confluence request failed: HTTP {status} from {endpoint}: {snippet}"
            )
        try:
            payload = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"confluence returned malformed JSON from {endpoint}: {exc}") from exc
        if not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
            raise ValueError(
                f"confluence response from {endpoint} is not the expected JSON object "
                f"with a 'results' list"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_CONFLUENCE_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Confluence configuration: {exc}")
    if len(variables) == 1:
        field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {field}=... to the constructor or "
    else:
        override = "pass base_url=/email=/api_token= to the constructor or "
    return ValueError(f"no Confluence configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: dict[str, str]) -> tuple[int, str]:
    """Default transport: one stdlib GET returning ``(status, body)``."""
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def _window_cql(cql_type: str, window: ExtractWindow) -> str:
    """CQL that is a deliberate superset of ``[start, end)``, built only from the window.

    Bounds are widened by ``_CQL_MARGIN`` (CQL literals are minute-precision
    and site-timezone relative) and floored/ceiled to whole minutes so the
    server-side range can only over-fetch; the exact half-open re-check in
    ``_page_rows`` is what makes the emitted window exact.
    """
    lower = (window.start.astimezone(UTC) - _CQL_MARGIN).replace(second=0, microsecond=0)
    upper = _ceil_minute(window.end.astimezone(UTC) + _CQL_MARGIN)
    return (
        f'type = {cql_type} AND lastmodified >= "{lower:%Y-%m-%d %H:%M}" '
        f'AND lastmodified < "{upper:%Y-%m-%d %H:%M}" ORDER BY lastmodified asc'
    )


def _ceil_minute(value: datetime) -> datetime:
    if value.second or value.microsecond:
        return value.replace(second=0, microsecond=0) + timedelta(minutes=1)
    return value


def _next_link(payload: dict[str, Any]) -> str | None:
    """The body's ``_links.next`` cursor URL, absent when the last page is reached."""
    links = payload.get("_links")
    if not isinstance(links, dict):
        return None
    next_link = links.get("next")
    if isinstance(next_link, str) and next_link:
        return next_link
    return None


def _resolve_next(root: str, link: str) -> str:
    """Resolve a returned cursor URL against the site's ``/wiki`` base.

    Absolute URLs are used as-is, per Atlassian's instruction to follow the
    links the API returns rather than constructing offsets.
    """
    if link.startswith(("http://", "https://")):
        return link
    if link.startswith("/wiki"):
        return root + link
    if link.startswith("/"):
        return f"{root}/wiki{link}"
    return f"{root}/wiki/{link}"


def _page_rows(
    definition: ConfluenceStream, payload: dict[str, Any], window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project one page to declared rows with an exact ``[start, end)`` filter."""
    spec = definition.spec
    results: list[Any] = payload["results"]
    for column, path in definition.field_map.items():
        if results and all(_lookup(result, path) is _MISSING for result in results):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"Confluence response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for result in results:
        row: dict[str, Any] = {}
        for column, path in definition.field_map.items():
            value = _lookup(result, path)
            if value is _MISSING or value is None:
                row[column] = None
            elif isinstance(spec.schema.field(column).type, pa.TimestampType):
                row[column] = _parse_timestamp(value, spec.name, column)
            elif isinstance(value, str):
                row[column] = value
            else:
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} expected a string, "
                    f"got {type(value).__name__}"
                )
        time_value = row.get(definition.time_field)
        if time_value is None or not (window.start <= time_value < window.end):
            continue
        row["event_date"] = time_value.date()
        rows.append(row)
    return rows


def _lookup(result: Any, path: str) -> Any:
    """Resolve a dotted path in one response row; return ``_MISSING`` when a key is absent.

    A null ancestor (e.g. ``"space": null``) resolves to ``None`` — the field
    is present as null, not absent, so record-level nullability never counts as
    schema drift.
    """
    node = result
    for part in path.split("."):
        if node is None:
            return None
        if not isinstance(node, dict) or part not in node:
            return _MISSING
        node = node[part]
    return node


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime | None:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an ISO 8601 timestamp, "
            f"got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable timestamp {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)
