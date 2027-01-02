"""Jenkins source connector: window-bounded streams over the remote access API.

Endpoints (read-only GETs only):

- ``GET {url}/api/json?tree=jobs[name]`` enumerates the controller's
  top-level jobs; an ``fnmatch`` pattern (constructor ``job_pattern``,
  default ``"*"``) selects the job set, processed in ascending name order.
- ``GET {url}/job/<name>/api/json?tree=allBuilds[...]{off,off+99}`` reads one
  matched job's newest-first build list in tree range-specifier pages,
  stopping at the first build older than the window start (``allBuilds``, not
  the 100-capped ``builds``, so deep windows are never silently truncated).

Authentication: HTTP Basic with a user API token
(``Authorization: Basic base64(user:token)``). The URL, user, and token come
from constructor arguments (``url``, ``user``, ``token``) falling back to the
``BALT_JENKINS_URL``, ``BALT_JENKINS_USER``, and ``BALT_JENKINS_TOKEN``
environment variables; nothing is hardcoded. GETs need no CSRF crumb
(official remote API docs), so ``/crumbIssuer`` is never called.

Windowing: Jenkins offers no server-side time filter, so the half-open
``[start, end)`` interval is re-checked client-side against each build's
``timestamp`` (epoch milliseconds -> UTC), with bounds derived solely from
the ``ExtractWindow`` — never the wall clock.

HTTP uses only the standard library (core stays pyarrow-only) behind an
injectable ``transport=`` seam: non-2xx statuses become ``JenkinsAPIError``
(status, endpoint, body snippet; 401/403 worded as authentication/
authorization failure), connection-level ``urllib.error.URLError`` becomes
``ConnectionError`` chained from the original error, and malformed JSON or a
non-object payload raises ``ValueError``. The whole window is fetched before
the first batch is yielded, so a failed request never emits partial results.
"""

import base64
import fnmatch
import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.jenkins.schemas import BUILDS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "JenkinsAPIError",
    "JenkinsConnector",
    "JenkinsSettings",
    "JenkinsStream",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_JENKINS_"
_URL_ENV = _ENV_PREFIX + "URL"
_USER_ENV = _ENV_PREFIX + "USER"
_TOKEN_ENV = _ENV_PREFIX + "TOKEN"
_PAGE_SIZE = 100  # allBuilds{off,off+99}: half-open [off, off + 100)
_BATCH_ROWS = 10_000

#: Declared column -> source key within one build object (flat ``Run`` export).
_SOURCE_KEYS: tuple[tuple[str, str], ...] = (
    ("number", "number"),
    ("id", "id"),
    ("display_name", "displayName"),
    ("result", "result"),
    ("building", "building"),
    ("duration_ms", "duration"),
    ("url", "url"),
    ("description", "description"),
)
_INT_COLUMNS = frozenset({"number", "duration_ms"})
_BOOL_COLUMNS = frozenset({"building"})

#: Build fields requested via the ``tree`` parameter, in declaration order.
_TREE_FIELDS = "number,id,displayName,result,building,timestamp,duration,url,description"


class JenkinsSettings(BaseSettings):
    """Environment configuration for the Jenkins connector.

    Loadable via ``JenkinsSettings()`` directly from the ``BALT_JENKINS_*``
    environment variables; every field description names its exact variable so
    the class surfaces it in IDEs. Explicit ``JenkinsConnector`` constructor
    arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    url: str = Field(
        description=(
            "Jenkins controller base URL used for the remote access API, "
            f"e.g. https://jenkins.example.com (environment variable: {_URL_ENV})."
        )
    )
    user: str = Field(
        description=(
            "Jenkins user login sent as HTTP Basic with the API token "
            f"(environment variable: {_USER_ENV})."
        )
    )
    token: str = Field(
        description=(
            "Jenkins API token used for HTTP Basic authentication "
            f"(environment variable: {_TOKEN_ENV})."
        )
    )


_ENV_VARS = {
    "url": _URL_ENV,
    "user": _USER_ENV,
    "token": _TOKEN_ENV,
}


class JenkinsAPIError(Exception):
    """A non-2xx Jenkins response; carries status, endpoint, and body snippet."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``. Non-2xx statuses
#: come back as a ``TransportResponse`` (the default stdlib transport reads
#: urllib's ``HTTPError`` body); connection-level ``urllib.error.URLError``
#: propagates to the caller — the connector translates both.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


@dataclass(frozen=True, slots=True)
class JenkinsStream:
    """Binds the declared stream spec to a job-name ``fnmatch`` pattern."""

    spec: StreamSpec
    job_pattern: str = "*"


class JenkinsConnector:
    """Extract window-bounded Jenkins builds as the fixed ``builds`` stream.

    Configuration resolves constructor-first (``url``, ``user``, ``token``)
    with a fallback to the ``BALT_JENKINS_*`` environment variables; missing
    values raise naming the variable. ``transport=`` swaps the default stdlib
    HTTP implementation for a canned-response fake in tests.
    """

    name = "jenkins"

    def __init__(
        self,
        url: str | None = None,
        user: str | None = None,
        token: str | None = None,
        *,
        job_pattern: str = "*",
        transport: Transport | None = None,
    ) -> None:
        self._url = url
        self._user = user
        self._token = token
        self._transport: Transport = transport if transport is not None else _stdlib_transport
        self._streams = (JenkinsStream(spec=BUILDS_SPEC, job_pattern=job_pattern),)
        self._by_name = {definition.spec.name: definition for definition in self._streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        base, user, token = self._config()
        auth = base64.b64encode(f"{user}:{token}".encode()).decode("ascii")
        headers = {"Authorization": f"Basic {auth}", "Accept": "application/json"}
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        # The whole window is fetched before the first batch is yielded: a
        # failed request raises here and can never emit partial results.
        rows: list[dict[str, Any]] = []
        for job in self._jobs(base, headers, definition.job_pattern):
            rows.extend(self._fetch_job(definition.spec, base, headers, job, start, end))
        rows.sort(key=lambda row: (row["job"], row["number"]))
        return _batches(rows, definition.spec)

    def _resolve(self, stream: str) -> JenkinsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("url", self._url),
                ("user", self._user),
                ("token", self._token),
            )
            if value is not None
        }
        try:
            settings = JenkinsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.url.rstrip("/"), settings.user, settings.token

    def _request(self, url: str, headers: Mapping[str, str]) -> str:
        """Fetch ``url`` through the transport seam; return a 2xx response's body."""
        try:
            response = self._transport(url, headers)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Jenkins request to {url} failed: {exc.reason}") from exc
        if not 200 <= response.status < 300:
            snippet = " ".join(response.body.split())[:200]
            detail = f": {snippet}" if snippet else ""
            if response.status == 401:
                raise JenkinsAPIError(
                    f"Jenkins authentication failed (status 401) for {url}{detail}"
                )
            if response.status == 403:
                raise JenkinsAPIError(
                    f"Jenkins authorization failed (status 403) for {url}{detail}"
                )
            raise JenkinsAPIError(
                f"Jenkins API request failed (status {response.status}) for {url}{detail}"
            )
        return response.body

    def _jobs(self, base: str, headers: Mapping[str, str], pattern: str) -> list[str]:
        """Enumerate top-level job names matching ``pattern``, ascending by name."""
        url = f"{base}/api/json?tree=jobs[name]"
        payload = _decode_object(self._request(url, headers), url)
        entries = payload.get("jobs")
        if not isinstance(entries, list):
            raise ValueError(
                f"Jenkins response for {url} is missing the 'jobs' list "
                f"(got {type(entries).__name__})"
            )
        names: list[str] = []
        for entry in entries:
            if not isinstance(entry, Mapping) or not isinstance(entry.get("name"), str):
                raise ValueError(
                    f"Jenkins response for {url} contains a job entry without a "
                    f"'name' string ({type(entry).__name__})"
                )
            names.append(cast(str, entry["name"]))
        return sorted(name for name in names if fnmatch.fnmatchcase(name, pattern))

    def _fetch_job(
        self,
        spec: StreamSpec,
        base: str,
        headers: Mapping[str, str],
        job: str,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page one job's newest-first ``allBuilds`` list down to the window."""
        rows: list[dict[str, Any]] = []
        offset = 0
        while True:
            url = _builds_url(base, job, offset)
            payload = _decode_object(self._request(url, headers), url)
            page = payload.get("allBuilds")
            if not isinstance(page, list):
                raise ValueError(
                    f"Jenkins response for {url} is missing the 'allBuilds' list "
                    f"(got {type(page).__name__})"
                )
            builds: list[Mapping[str, Any]] = []
            for item in page:
                if not isinstance(item, dict):
                    raise ValueError(
                        f"Jenkins response for {url} contains a non-object build entry "
                        f"({type(item).__name__})"
                    )
                builds.append(cast(dict[str, Any], item))
            _require_declared_fields(spec, builds, url)
            stop = False
            for build in builds:  # newest-first by timestamp within a job
                timestamp = _parse_timestamp(spec, build, url)
                if timestamp >= end:
                    continue  # newer than the window: keep scanning
                if timestamp < start:
                    stop = True  # crossed the window start; older pages cannot help
                    break
                rows.append(_project(spec, job, build, timestamp, url))
            if stop or len(builds) < _PAGE_SIZE:
                break  # boundary crossed or the list is exhausted (short/empty page)
            offset += _PAGE_SIZE
        return rows


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_JENKINS_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[name] for name in missing if name in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Jenkins configuration: {exc}")
    arguments = "/".join(f"{name}=" for name in missing)
    return ValueError(
        f"no Jenkins configuration: pass {arguments} to the constructor or set "
        f"{', '.join(variables)}"
    )


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: stdlib GET; HTTP errors come back as status responses."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return TransportResponse(
                status=response.status,
                body=response.read().decode("utf-8", errors="replace"),
                headers=dict(response.headers.items()),
            )
    except urllib.error.HTTPError as exc:
        return TransportResponse(
            status=exc.code,
            body=exc.read().decode("utf-8", errors="replace"),
            headers=dict(exc.headers.items()) if exc.headers else {},
        )


def _builds_url(base: str, job: str, offset: int) -> str:
    """One ``allBuilds`` tree range page: half-open ``[offset, offset + 100)``."""
    quoted = urllib.parse.quote(job, safe="")
    last = offset + _PAGE_SIZE - 1
    return f"{base}/job/{quoted}/api/json?tree=allBuilds[{_TREE_FIELDS}]{{{offset},{last}}}"


def _decode_object(body: str, url: str) -> dict[str, Any]:
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Jenkins response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(
            f"Jenkins response for {url} is not a JSON object (got {type(data).__name__})"
        )
    return cast(dict[str, Any], data)


def _require_declared_fields(
    spec: StreamSpec, builds: list[Mapping[str, Any]], url: str
) -> None:
    """Raise before any batch if a declared field is absent from every build of a page."""
    if not builds:
        return
    for column, key in _SOURCE_KEYS:
        if not any(key in build for build in builds):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} missing from "
                f"Jenkins response for {url}"
            )


def _parse_timestamp(spec: StreamSpec, build: Mapping[str, Any], url: str) -> datetime:
    """Parse a build's ``timestamp`` (epoch milliseconds) as an aware UTC datetime."""
    if "timestamp" not in build:
        raise ValueError(
            f"stream {spec.name!r}: declared field 'timestamp' missing from "
            f"Jenkins response for {url}"
        )
    value = build["timestamp"]
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(
            f"stream {spec.name!r}: field 'timestamp' must be epoch milliseconds, "
            f"got {value!r}"
        )
    seconds, millis = divmod(value, 1000)  # exact: no float rounding of epoch ms
    return datetime.fromtimestamp(seconds, tz=UTC) + timedelta(milliseconds=millis)


def _project(
    spec: StreamSpec,
    job: str,
    build: Mapping[str, Any],
    timestamp: datetime,
    url: str,
) -> dict[str, Any]:
    """Project one build onto exactly the declared columns (undeclared fields dropped)."""
    row: dict[str, Any] = {"job": job}
    for column, key in _SOURCE_KEYS:
        value = build.get(key)
        if column in _INT_COLUMNS:
            if not isinstance(value, int) or isinstance(value, bool):
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} must be an integer "
                    f"(missing or wrong type), got {value!r}, for {url}"
                )
            row[column] = value
        elif column in _BOOL_COLUMNS:
            if not isinstance(value, bool):
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} must be a boolean "
                    f"(missing or wrong type), got {value!r}, for {url}"
                )
            row[column] = value
        else:
            row[column] = None if value is None else str(value)
    row["timestamp"] = timestamp
    row["event_date"] = timestamp.date()  # derived UTC partition column
    return row


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
