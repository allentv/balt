"""LaunchDarkly source connector: window-bounded streams over the REST API.

Endpoints (all served at ``https://app.launchdarkly.com``):

- ``GET /api/v2/flags/{projectKey}`` — paged with ``limit``/``offset`` until
  ``items`` is empty or ``offset`` reaches ``totalCount``; windowed on each
  flag's ``creationDate`` (epoch milliseconds), re-checked client-side against
  the exact half-open ``[start, end)`` interval (the list endpoint exposes no
  modification timestamp, so flag *modifications* live in ``audit_events``).
- ``GET /api/v2/auditlog`` — ``after``/``before`` epoch-ms bounds derived only
  from the ``ExtractWindow`` (``after = start − 1`` so the start millisecond
  stays reachable), ``limit=20`` pages followed through ``_links.next``;
  windowed on the entry ``date``, re-checked client-side half-open.
- ``GET /api/v2/projects/{projectKey}/environments`` — ``_links.next``-paged
  current configuration. Environment objects carry no timestamp, so the stream
  is audit-correlated: an environment row is emitted only when its own resource
  has an in-window audit event (``spec=proj/<key>:env/*`` fetch), with
  ``changed_at`` set to the latest such event time. Environment SDK keys
  (``apiKey``, ``mobileKey``) are never projected.

Authentication sends the raw access token in the ``Authorization`` header (no
Bearer prefix, per the LaunchDarkly docs) plus ``LD-API-Version: 20240415``.
The token and project key come from constructor arguments falling back to the
``BALT_LAUNCHDARKLY_API_TOKEN`` and ``BALT_LAUNCHDARKLY_PROJECT_KEY``
environment variables; nothing is hardcoded.

HTTP uses only the standard library (core stays pyarrow + pydantic-settings)
behind an injectable ``transport=`` seam. The whole window is buffered before
the first batch is yielded, rows sort deterministically (``key`` for
flags/environments, ``(date, id)`` for audit events) and JSON columns
serialize canonically, so repeated extraction of an unchanged account is
byte-identical. HTTP 429 is reported with the API's ``rate_limited`` code and
never retried in-process — the orchestrator re-runs the same window, which
stays idempotent.
"""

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
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.launchdarkly.schemas import (
    AUDIT_LOGS_SPEC,
    ENVIRONMENTS_SPEC,
    FLAGS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "LaunchDarklyAPIError",
    "LaunchDarklyConnector",
    "LaunchDarklySettings",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_LAUNCHDARKLY_"
_TOKEN_ENV = _ENV_PREFIX + "API_TOKEN"
_PROJECT_ENV = _ENV_PREFIX + "PROJECT_KEY"
_BASE_URL = "https://app.launchdarkly.com"
_API_VERSION = "20240415"
_FLAGS_PAGE = 100  # max page size for /api/v2/flags in API version 20240415
_AUDIT_PAGE = 20  # max page size for /api/v2/auditlog
_BATCH_ROWS = 10_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MILLIS = timedelta(milliseconds=1)

#: Declared column -> source path within one record (``None`` marks the
#: stream's window column, which is projected from the parsed window time).
_COLUMN_PATHS: dict[str, tuple[tuple[str, tuple[str, ...] | None], ...]] = {
    FLAGS_SPEC.name: (
        ("key", ("key",)),
        ("name", ("name",)),
        ("description", ("description",)),
        ("kind", ("kind",)),
        ("creation_date", None),
        ("tags", ("tags",)),
        ("variations", ("variations",)),
        ("defaults", ("defaults",)),
        ("environments", ("environments",)),
    ),
    ENVIRONMENTS_SPEC.name: (
        ("key", ("key",)),
        ("name", ("name",)),
        ("changed_at", None),
        ("color", ("color",)),
        ("default_ttl", ("defaultTtl",)),
        ("secure_mode", ("secureMode",)),
        ("default_track_events", ("defaultTrackEvents",)),
        ("require_comments", ("requireComments",)),
        ("confirm_changes", ("confirmChanges",)),
        ("critical", ("critical",)),
        ("tags", ("tags",)),
    ),
    AUDIT_LOGS_SPEC.name: (
        ("id", ("_id",)),
        ("date", None),
        ("kind", ("kind",)),
        ("name", ("name",)),
        ("description", ("description",)),
        ("short_description", ("shortDescription",)),
        ("comment", ("comment",)),
        ("title", ("title",)),
        ("title_verb", ("titleVerb",)),
        ("member_id", ("member", "_id")),
        ("member_email", ("member", "email")),
        ("token_id", ("token", "_id")),
        ("token_name", ("token", "name")),
        ("target_name", ("target", "name")),
        ("target_resources", ("target", "resources")),
        ("accesses", ("accesses",)),
    ),
}

#: Source key of each stream's window field (checked for page-level presence;
#: ``environments`` has none — ``changed_at`` is join-derived from the audit
#: log, so it is never expected from the environment response).
_WINDOW_SOURCE: dict[str, tuple[str, tuple[str, ...]]] = {
    FLAGS_SPEC.name: ("creation_date", ("creationDate",)),
    AUDIT_LOGS_SPEC.name: ("date", ("date",)),
}

#: Page-level presence check: a declared column absent from *every* record of
#: a fetched page raises naming the stream and column before any batch
#: (design.md Decision 11); a column absent from only some records emits NULL
#: for those rows (JSON-absent ≡ SQL NULL, which is why every column is
#: nullable). Derived ``event_date`` is local, so it is never expected.
_REQUIRED_PATHS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    name: tuple(
        [(column, path) for column, path in paths if path is not None]
        + ([_WINDOW_SOURCE[name]] if name in _WINDOW_SOURCE else [])
    )
    for name, paths in _COLUMN_PATHS.items()
}

#: Columns whose source value is a JSON array/object and serializes to
#: canonical JSON (``sort_keys=True``, compact separators).
_JSON_COLUMNS: dict[str, frozenset[str]] = {
    FLAGS_SPEC.name: frozenset({"tags", "variations", "defaults", "environments"}),
    ENVIRONMENTS_SPEC.name: frozenset({"tags"}),
    AUDIT_LOGS_SPEC.name: frozenset({"target_resources", "accesses"}),
}

#: Deterministic batch order per stream: ``key`` for flags/environments,
#: ``(date, id)`` for audit events (``_id`` is unique, a total order).
_SORT_COLUMNS: dict[str, tuple[str, ...]] = {
    FLAGS_SPEC.name: ("key",),
    ENVIRONMENTS_SPEC.name: ("key",),
    AUDIT_LOGS_SPEC.name: ("date", "id"),
}


class LaunchDarklySettings(BaseSettings):
    """Environment configuration for the LaunchDarkly connector.

    Loads directly from the ``BALT_LAUNCHDARKLY_*`` environment variables with
    no arguments; each field description names its exact variable so IDEs
    surface the settings. The connector lets explicit constructor arguments
    win over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    api_token: str | None = Field(
        default=None,
        description=(
            "LaunchDarkly access token sent verbatim in the Authorization header "
            f"(no scheme prefix); loaded from the {_TOKEN_ENV} environment variable."
        ),
    )
    project_key: str | None = Field(
        default=None,
        description=(
            "LaunchDarkly project key addressing /api/v2/flags/{projectKey}; "
            f"loaded from the {_PROJECT_ENV} environment variable."
        ),
    )


class LaunchDarklyAPIError(Exception):
    """A failed LaunchDarkly response; carries status, endpoint, and error code."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class LaunchDarklyConnector:
    """Extract the fixed-schema ``flags``, ``environments``, and ``audit_events``
    streams from LaunchDarkly.

    Configuration resolves constructor-first (``api_token``, ``project_key``)
    with a fallback to the ``BALT_LAUNCHDARKLY_*`` environment variables;
    missing values raise naming the variable. ``transport=`` swaps the default
    stdlib HTTP implementation for a canned-response fake in tests.
    """

    name = "launchdarkly"

    def __init__(
        self,
        api_token: str | None = None,
        project_key: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._api_token = api_token
        self._project_key = project_key
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (FLAGS_SPEC, ENVIRONMENTS_SPEC, AUDIT_LOGS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        token, project = self._config()
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {
            "Authorization": token,
            "LD-API-Version": _API_VERSION,
            "Accept": "application/json",
        }
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        if spec.name == FLAGS_SPEC.name:
            rows = self._fetch_flags(spec, project, headers, start, end)
        elif spec.name == ENVIRONMENTS_SPEC.name:
            rows = self._fetch_environments(project, headers, start, end)
        else:
            entries = self._fetch_audit(spec, project, headers, start, end, env_scoped=False)
            rows = [_project(AUDIT_LOGS_SPEC, item, when) for item, when in entries]
        rows.sort(key=_sort_key(spec.name))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment; an omitted
        # argument (None) falls through to the environment, an empty string
        # fails the check below naming the variable that would fix it.
        settings = LaunchDarklySettings()
        token = self._api_token if self._api_token is not None else settings.api_token
        if not token:
            raise ValueError(
                f"no LaunchDarkly API token: pass api_token=... to the constructor "
                f"or set {_TOKEN_ENV}"
            )
        project = self._project_key if self._project_key is not None else settings.project_key
        if not project:
            raise ValueError(
                f"no LaunchDarkly project key: pass project_key=... to the constructor "
                f"or set {_PROJECT_ENV}"
            )
        return token, project

    def _send(self, url: str, headers: Mapping[str, str]) -> str:
        """One transport call with LaunchDarkly-aware error translation."""
        try:
            response = self._transport(url, headers)
        except urllib.error.URLError as exc:
            raise ConnectionError(
                f"LaunchDarkly request to {url} could not be reached: {exc}"
            ) from exc
        if not 200 <= response.status < 300:
            raise _api_error(response.status, response.body, url)
        return response.body

    def _get_json(self, url: str, headers: Mapping[str, str]) -> dict[str, Any]:
        """GET one page, failing naming the endpoint on malformed/wrong-shape JSON."""
        body = self._send(url, headers)
        try:
            payload = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"LaunchDarkly API response for {url} is not valid JSON: {exc}"
            ) from exc
        if not isinstance(payload, dict):
            raise ValueError(
                f"LaunchDarkly API response for {url} is not a JSON object "
                f"(got {type(payload).__name__})"
            )
        return cast(dict[str, Any], payload)

    def _fetch_flags(
        self,
        spec: StreamSpec,
        project: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page the flag list, keeping flags created inside ``[start, end)``."""
        rows: list[dict[str, Any]] = []
        offset = 0
        while True:
            query = urllib.parse.urlencode({"limit": str(_FLAGS_PAGE), "offset": str(offset)})
            url = f"{_BASE_URL}/api/v2/flags/{urllib.parse.quote(project, safe='')}?{query}"
            payload = self._get_json(url, headers)
            items = _items(payload, url)
            _require_declared(spec, items, url)
            for item in items:
                when = _parse_epoch_ms(_dig(item, ("creationDate",))[0])
                if when is None or not (start <= when < end):
                    continue  # exact half-open filtering, independent of API inclusiveness
                rows.append(_project(spec, item, when))
            offset += _FLAGS_PAGE
            total = payload.get("totalCount")
            if not items or (
                isinstance(total, int) and not isinstance(total, bool) and offset >= total
            ):
                break  # empty page or exhausted totalCount: no further requests
        return rows

    def _fetch_audit(
        self,
        spec: StreamSpec,
        project: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        env_scoped: bool,
    ) -> list[tuple[dict[str, Any], datetime]]:
        """Follow ``_links.next`` through the audit log, keeping in-window entries.

        ``env_scoped`` narrows server-side to the project's environment
        resources (``spec=proj/<key>:env/*``); the client-side half-open check
        stays authoritative either way.
        """
        params: dict[str, str | int] = {
            "after": _epoch_ms(start) - 1,  # inclusive of the start millisecond
            "before": _epoch_ms(end),
            "limit": str(_AUDIT_PAGE),
        }
        if env_scoped:
            params["spec"] = f"proj/{project}:env/*"
        url = f"{_BASE_URL}/api/v2/auditlog?{urllib.parse.urlencode(params)}"
        entries: list[tuple[dict[str, Any], datetime]] = []
        while url:
            payload = self._get_json(url, headers)
            items = _items(payload, url)
            _require_declared(spec, items, url)
            for item in items:
                when = _parse_epoch_ms(_dig(item, ("date",))[0])
                if when is None or not (start <= when < end):
                    continue  # exact half-open filtering, authoritative over server bounds
                entries.append((item, when))
            url = _next_url(payload, url)
        return entries

    def _fetch_environments(
        self,
        project: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Emit current configuration of environments changed inside the window."""
        entries = self._fetch_audit(
            AUDIT_LOGS_SPEC, project, headers, start, end, env_scoped=True
        )
        changed: dict[str, datetime] = {}
        for item, when in entries:
            for key in _marked_environments(item):
                if key not in changed or when > changed[key]:
                    changed[key] = when  # one row per environment, latest in-window event
        if not changed:
            return []  # no in-window environment change: zero-row stream
        url = (
            f"{_BASE_URL}/api/v2/projects/{urllib.parse.quote(project, safe='')}/environments"
        )
        rows: list[dict[str, Any]] = []
        while url:
            payload = self._get_json(url, headers)
            items = _items(payload, url)
            _require_declared(ENVIRONMENTS_SPEC, items, url)
            for item in items:
                key = _dig(item, ("key",))[0]
                if not isinstance(key, str) or key not in changed:
                    continue  # unchanged environments belong to no window
                rows.append(_project(ENVIRONMENTS_SPEC, item, changed[key]))
            url = _next_url(payload, url)
        return rows


_BY_NAME: dict[str, StreamSpec] = {
    spec.name: spec for spec in (FLAGS_SPEC, ENVIRONMENTS_SPEC, AUDIT_LOGS_SPEC)
}


def _sort_key(stream: str) -> Callable[[dict[str, Any]], tuple[Any, ...]]:
    columns = _SORT_COLUMNS[stream]
    return lambda row: tuple(row[column] for column in columns)


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: one stdlib GET returning status, body, and headers."""
    request = urllib.request.Request(url, headers=dict(headers))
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


def _api_error(status: int, body: str, url: str) -> LaunchDarklyAPIError:
    """Translate a non-2xx response using the API's ``{code, message}`` body."""
    code: object = None
    message: object = None
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict):
        code = payload.get("code")
        message = payload.get("message")
    if code is not None or message is not None:
        detail = f"code={code!r}, message={message!r}"
    else:
        detail = " ".join(body.split())[:200] or "empty body"
    if status in (401, 403):
        return LaunchDarklyAPIError(
            f"LaunchDarkly authentication failed (status {status}) for {url} ({detail}); "
            f"the API token is invalid or revoked, or it lacks read scope on the "
            f"project — check {_TOKEN_ENV}"
        )
    if status == 429:
        return LaunchDarklyAPIError(
            f"LaunchDarkly rate limited (status 429) for {url} ({detail}); "
            f"no automatic retry — rerun the same window"
        )
    return LaunchDarklyAPIError(
        f"LaunchDarkly API request failed (status {status}) for {url} ({detail})"
    )


def _items(payload: Mapping[str, Any], url: str) -> list[dict[str, Any]]:
    """Extract the ``items`` collection, failing naming the endpoint otherwise."""
    items = payload.get("items")
    if not isinstance(items, list):
        raise ValueError(
            f"LaunchDarkly API response for {url} has no 'items' collection "
            f"(got {type(items).__name__})"
        )
    records: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            raise ValueError(
                f"LaunchDarkly API response for {url} contains a non-object entry "
                f"({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records


def _next_url(payload: Mapping[str, Any], url: str) -> str | None:
    """Absolute ``_links.next`` target of a paginated collection, or ``None``."""
    links = payload.get("_links")
    if links is None:
        return None
    if not isinstance(links, Mapping):
        raise ValueError(
            f"LaunchDarkly API response for {url} has a malformed '_links' section "
            f"({type(links).__name__})"
        )
    nxt: object = links.get("next")
    if nxt is None:
        return None
    if isinstance(nxt, Mapping):
        nxt = nxt.get("href")
    if not isinstance(nxt, str) or not nxt:
        raise ValueError(
            f"LaunchDarkly API response for {url} has a malformed '_links.next' "
            f"target ({type(nxt).__name__})"
        )
    return urllib.parse.urljoin(f"{_BASE_URL}/", nxt)


def _dig(record: Mapping[str, Any], path: tuple[str, ...]) -> tuple[Any, bool]:
    """Walk a nested path; return ``(value, present)``.

    A null intermediate (e.g. ``"member": null``) is present with a null
    value; a missing key is absent.
    """
    node: Any = record
    for key in path:
        if node is None:
            return None, True
        if not isinstance(node, Mapping) or key not in node:
            return None, False
        node = node[key]
    return node, True


def _require_declared(spec: StreamSpec, records: list[dict[str, Any]], url: str) -> None:
    """Raise before any batch if a declared field is absent from every record."""
    if not records:
        return
    for column, path in _REQUIRED_PATHS[spec.name]:
        if not any(_dig(record, path)[1] for record in records):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} missing from "
                f"LaunchDarkly response for {url}"
            )


def _parse_epoch_ms(value: Any) -> datetime | None:
    """Parse an epoch-millisecond window time; null/unparsable excludes the record.

    Tolerant of the numeric *string* form: the OpenAPI schema types the audit
    ``date`` as ``int64`` while rendering its example as a quoted string.
    """
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, str):
        try:
            millis = int(value.strip())
        except ValueError:
            return None
    elif isinstance(value, int):
        millis = value
    elif isinstance(value, float) and value.is_integer():
        millis = int(value)
    else:
        return None
    return _EPOCH + millis * _MILLIS


def _epoch_ms(value: datetime) -> int:
    """Exact epoch milliseconds of a tz-aware instant (no float rounding)."""
    return (value - _EPOCH) // _MILLIS


def _project(
    spec: StreamSpec, record: Mapping[str, Any], when: datetime
) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared dropped)."""
    json_columns = _JSON_COLUMNS[spec.name]
    row: dict[str, Any] = {}
    for column, path in _COLUMN_PATHS[spec.name]:
        if path is None:  # the stream's window column: projected from parsed time
            row[column] = when
            continue
        value, _present = _dig(record, path)
        if value is None:
            row[column] = None  # JSON-absent ≡ SQL NULL (page check above ran first)
        elif column in json_columns:
            row[column] = json.dumps(value, sort_keys=True, separators=(",", ":"))
        else:
            row[column] = _coerce(spec.schema.field(column).type, value, spec.name, column)
    row["event_date"] = when.date()  # derived UTC partition column
    return row


def _coerce(field_type: pa.DataType, value: Any, stream: str, column: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if pa.types.is_boolean(field_type):
        if not isinstance(value, bool):
            raise ValueError(
                f"stream {stream!r}: field {column!r} must be a boolean, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_integer(field_type):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"stream {stream!r}: field {column!r} must be an integer, "
                f"got {type(value).__name__}"
            )
        return value
    if isinstance(value, str):
        return value
    raise ValueError(
        f"stream {stream!r}: field {column!r} must be a string, "
        f"got {type(value).__name__}"
    )


def _marked_environments(entry: Mapping[str, Any]) -> set[str]:
    """The environment keys this audit entry marks (possibly none).

    An entry marks an environment when one of its ``target.resources``
    specifiers has ``env/<key>`` as its *terminal* segment: ``proj/P:env/E``
    marks ``E``, while ``proj/P:env/E:flag/F`` is a flag change and marks
    nothing. Entries whose specifiers are absent or unparseable mark nothing
    (JSON-absent ≡ SQL NULL, never an error).
    """
    target = entry.get("target")
    resources = target.get("resources") if isinstance(target, Mapping) else None
    if not isinstance(resources, list):
        return set()
    marked: set[str] = set()
    for resource in resources:
        if not isinstance(resource, str):
            continue
        terminal = resource.rsplit(":", 1)[-1]
        if terminal.startswith("env/"):
            key = terminal[len("env/") :]
            if key:
                marked.add(key)
    return marked


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)
