"""Jira Cloud source connector: window-bounded issue streams over the enhanced JQL search.

Extracts from ``GET /rest/api/3/search/jql`` (the successor of the deprecated
``/rest/api/3/search``), paged via ``nextPageToken``. Requests are Basic-auth
(``base64(email:api_token)``) against the site in ``BALT_JIRA_BASE_URL``, using
``BALT_JIRA_EMAIL`` and ``BALT_JIRA_API_TOKEN``; each setting is also a
constructor argument that overrides the environment. Environment values load
through the ``JiraSettings`` class (``pydantic-settings``), whose field
descriptions name the exact variables. HTTP comes from the standard library
behind an injectable ``transport=`` seam, so core stays pyarrow-only and tests
never touch the network.

The window maps to JQL ``updated >= start AND updated < end ORDER BY updated
ASC, key ASC`` built purely from the ``ExtractWindow`` (never wall clock), and
every parsed ``updated`` value is re-checked against the half-open interval so
sub-second bounds stay exact despite second-precision JQL literals. Projection
is spec-driven: the request asks for exactly the declared fields, undeclared
response fields are dropped, and a declared field missing from every issue in
a response raises before any batch of that page is emitted.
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
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.jira.schemas import ISSUES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["JiraConnector", "JiraSettings", "JiraStream", "Transport"]

_SEARCH_PATH = "/rest/api/3/search/jql"
_BASE_URL_ENV = "BALT_JIRA_BASE_URL"
_EMAIL_ENV = "BALT_JIRA_EMAIL"
_API_TOKEN_ENV = "BALT_JIRA_API_TOKEN"
# Documented maxResults cap of the enhanced JQL search endpoint ("max 5000 issues").
_PAGE_SIZE = 5_000
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
_WINDOW_FIELD = "updated"


class JiraSettings(BaseSettings):
    """Environment configuration for the Jira connector, loadable via ``JiraSettings()``.

    Every field description names its ``BALT_JIRA_*`` environment variable so
    the class surfaces the exact variable in IDEs; explicit ``JiraConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_JIRA_")

    base_url: str = Field(
        description=(
            "Jira site root URL, e.g. https://acme.atlassian.net "
            "(environment variable: BALT_JIRA_BASE_URL)."
        )
    )
    email: str = Field(
        description=(
            "Jira account email used for Basic authentication "
            "(environment variable: BALT_JIRA_EMAIL)."
        )
    )
    api_token: str = Field(
        description=(
            "Jira Cloud API token used for Basic authentication "
            "(environment variable: BALT_JIRA_API_TOKEN)."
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
class JiraStream:
    """Binds a declared stream schema to its Jira field mapping.

    ``field_map`` maps each schema column (except the derived ``event_date``)
    to the dotted path it is read from inside one Jira issue object; the same
    paths, minus the top-level ``key``, drive the request's ``fields``
    parameter.
    """

    spec: StreamSpec
    field_map: dict[str, str]


_ISSUES_FIELD_MAP: dict[str, str] = {
    "issue_key": "key",
    "summary": "fields.summary",
    "issue_type": "fields.issuetype.name",
    "status": "fields.status.name",
    "priority": "fields.priority.name",
    "assignee": "fields.assignee.displayName",
    "reporter": "fields.reporter.displayName",
    "resolution": "fields.resolution.name",
    "created": "fields.created",
    "updated": "fields.updated",
}

_STREAMS: tuple[JiraStream, ...] = (JiraStream(spec=ISSUES_SPEC, field_map=_ISSUES_FIELD_MAP),)
_BY_NAME: dict[str, JiraStream] = {stream.spec.name: stream for stream in _STREAMS}


class JiraConnector:
    """Extract window-bounded streams from Jira Cloud's enhanced JQL search.

    One fixed stream (``issues``) is declared up front from ``ISSUES_SPEC``.
    Configuration comes from ``base_url``/``email``/``api_token`` falling back
    to the ``BALT_JIRA_*`` environment variables; ``transport`` swaps the
    stdlib HTTP call for a test double.
    """

    name = "jira"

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
        endpoint = base_url.rstrip("/") + _SEARCH_PATH
        credentials = base64.b64encode(f"{email}:{api_token}".encode()).decode("ascii")
        headers = {"Authorization": f"Basic {credentials}", "Accept": "application/json"}
        return self._extract(definition, endpoint, headers, window)

    def _resolve(self, stream: str) -> JiraStream:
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
            settings = JiraSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.email, settings.api_token

    def _extract(
        self,
        definition: JiraStream,
        endpoint: str,
        headers: dict[str, str],
        window: ExtractWindow,
    ) -> Iterator[pa.RecordBatch]:
        spec = definition.spec
        params = {
            "jql": _window_jql(window),
            "fields": _query_fields(definition),
            "maxResults": str(_PAGE_SIZE),
        }
        rows: list[dict[str, Any]] = []
        token: str | None = None
        while True:
            payload = self._fetch(endpoint, headers, params, token)
            rows.extend(_page_rows(definition, payload, window))
            while len(rows) >= _BATCH_ROWS:
                yield pa.RecordBatch.from_pylist(rows[:_BATCH_ROWS], schema=spec.schema)
                del rows[:_BATCH_ROWS]
            token = payload.get("nextPageToken")
            if not token:
                break
        if rows:
            yield pa.RecordBatch.from_pylist(rows, schema=spec.schema)

    def _fetch(
        self,
        endpoint: str,
        headers: dict[str, str],
        params: dict[str, str],
        token: str | None,
    ) -> dict[str, Any]:
        query = dict(params)
        if token is not None:
            query["nextPageToken"] = token
        url = f"{endpoint}?{urllib.parse.urlencode(query)}"
        try:
            status, body = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"jira request to {endpoint} failed: {exc}") from exc
        if status in (401, 403):
            raise PermissionError(
                f"jira authentication failed: HTTP {status} from {endpoint}; "
                f"check {_EMAIL_ENV} and {_API_TOKEN_ENV}"
            )
        if not 200 <= status < 300:
            snippet = " ".join(body.split())[:200]
            raise RuntimeError(f"jira request failed: HTTP {status} from {endpoint}: {snippet}")
        try:
            payload = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"jira returned malformed JSON from {endpoint}: {exc}") from exc
        if not isinstance(payload, dict) or not isinstance(payload.get("issues"), list):
            raise ValueError(
                f"jira response from {endpoint} is not the expected JSON object "
                f"with an 'issues' list"
            )
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_JIRA_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Jira configuration: {exc}")
    if len(variables) == 1:
        field = next(name for name in missing if name in _ENV_VARS)
        override = f"pass {field}=... to the constructor or "
    else:
        override = "pass base_url=/email=/api_token= to the constructor or "
    return ValueError(f"no Jira configuration: {override}set {', '.join(variables)}")


def _stdlib_transport(url: str, headers: dict[str, str]) -> tuple[int, str]:
    """Default transport: one stdlib GET returning ``(status, body)``."""
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def _window_jql(window: ExtractWindow) -> str:
    """JQL for the half-open window ``[start, end)``, ordered with a stable tie-break."""
    start = _jql_literal(window.start)
    end = _jql_literal(window.end)
    return f'updated >= "{start}" AND updated < "{end}" ORDER BY updated ASC, key ASC'


def _jql_literal(value: datetime) -> str:
    utc = value.astimezone(UTC)
    return f"{utc.strftime('%Y-%m-%dT%H:%M:%S.')}{utc.microsecond // 1000:03d}+0000"


def _query_fields(definition: JiraStream) -> str:
    """Jira ``fields`` parameter: the declared projection, minus the always-on key."""
    names = [
        path.split(".", 2)[1]
        for path in definition.field_map.values()
        if path.startswith("fields.")
    ]
    return ",".join(names)


def _page_rows(
    definition: JiraStream, payload: dict[str, Any], window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project one page of issues to declared rows with an exact ``[start, end)`` filter."""
    spec = definition.spec
    issues: list[Any] = payload["issues"]
    for column, path in definition.field_map.items():
        if issues and all(_lookup(issue, path) is _MISSING for issue in issues):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} is missing from the "
                f"Jira response (dropped or renamed?)"
            )
    rows: list[dict[str, Any]] = []
    for issue in issues:
        row: dict[str, Any] = {}
        for column, path in definition.field_map.items():
            value = _lookup(issue, path)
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
        updated = row.get(_WINDOW_FIELD)
        if updated is None or not (window.start <= updated < window.end):
            continue
        row["event_date"] = updated.date()
        rows.append(row)
    return rows


def _lookup(issue: Any, path: str) -> Any:
    """Resolve a dotted path in one issue; return ``_MISSING`` when a key is absent.

    A null ancestor (e.g. ``"assignee": null``) resolves to ``None`` — the field
    is present as null, not absent, so record-level nullability never counts as
    schema drift.
    """
    node = issue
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
