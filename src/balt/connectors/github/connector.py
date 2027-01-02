"""GitHub source connector: window-bounded streams over the REST API.

Endpoint: ``GET https://api.github.com/repos/{owner}/{repo}/issues`` with
``state=all``, ``sort=updated``, ``direction=asc``, ``since`` carrying the
window start as ISO 8601, and ``per_page``/``page`` pagination followed
through the ``Link: rel="next"`` response header.

Authentication: ``Authorization: Bearer <PAT>`` alongside
``Accept: application/vnd.github+json`` and the pinned
``X-GitHub-Api-Version: 2022-11-28`` header. The token and repository come
from constructor arguments (``token``, ``repository``) falling back to the
``BALT_GITHUB_TOKEN`` and ``BALT_GITHUB_REPOSITORY`` environment variables;
nothing is hardcoded.

HTTP uses only the standard library (core stays pyarrow-only) behind an
injectable ``transport=`` seam. The API's ``since`` boundary semantics are
not contractually pinned, so every issue's ``updated_at`` is re-checked
against the half-open ``[start, end)`` interval client-side; items carrying
a ``pull_request`` key are dropped (GitHub's issues endpoints return pull
requests too); results are buffered, deduplicated by ``id``, and emitted
ordered by ``(updated_at, id)`` so reruns are deterministic.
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

from balt.connectors.github.schemas import ISSUES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "GitHubAPIError",
    "GitHubConnector",
    "GitHubSettings",
    "Transport",
    "TransportResponse",
]

_ENV_PREFIX = "BALT_GITHUB_"
_TOKEN_ENV = _ENV_PREFIX + "TOKEN"
_REPOSITORY_ENV = _ENV_PREFIX + "REPOSITORY"
_BASE_URL = "https://api.github.com"
_API_VERSION = "2022-11-28"
_PER_PAGE = 100
_BATCH_ROWS = 10_000

#: Declared column -> source path within one issue object (nested keys are
#: flattened, e.g. ``("user", "login")`` -> ``author_login``).
_SOURCE_PATHS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("id", ("id",)),
    ("number", ("number",)),
    ("title", ("title",)),
    ("state", ("state",)),
    ("state_reason", ("state_reason",)),
    ("body", ("body",)),
    ("author_login", ("user", "login")),
    ("labels", ("labels",)),
    ("assignees", ("assignees",)),
    ("comments", ("comments",)),
    ("created_at", ("created_at",)),
    ("updated_at", ("updated_at",)),
    ("closed_at", ("closed_at",)),
    ("html_url", ("html_url",)),
)
_PATHS_BY_COLUMN = dict(_SOURCE_PATHS)
_INT_COLUMNS = frozenset({"id", "number", "comments"})
_TIMESTAMP_COLUMNS = frozenset({"created_at", "updated_at", "closed_at"})
#: GitHub object-array columns: keep only each item's ``name``/``login``.
_LIST_KEYS = {"labels": "name", "assignees": "login"}
#: Windowing, deduplication, and ordering need these on every issue; a null
#: or absent value raises instead of degrading to NULL.
_REQUIRED_COLUMNS = frozenset({"id", "updated_at"})


class GitHubSettings(BaseSettings):
    """Environment-backed configuration for the GitHub connector.

    Loads directly from the ``BALT_GITHUB_*`` environment variables with no
    arguments; each field description names its exact variable so IDEs surface
    the settings. The connector lets explicit constructor arguments win over
    these environment values.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    token: str | None = Field(
        default=None,
        description=(
            "GitHub personal access token sent as `Authorization: Bearer <token>`; "
            f"loaded from the {_TOKEN_ENV} environment variable."
        ),
    )
    repository: str | None = Field(
        default=None,
        description=(
            "GitHub repository as owner/repo in /repos/{owner}/{repo}/issues; "
            f"loaded from the {_REPOSITORY_ENV} environment variable."
        ),
    )


class GitHubAPIError(Exception):
    """A non-2xx GitHub response; carries status, endpoint, and body message."""


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """Raw response surfaced by a transport: body plus the ``Link`` header."""

    body: bytes
    link: str | None = None


#: Seam for HTTP: takes ``(url, headers)`` and returns the raw response.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]


class GitHubConnector:
    """Extract the fixed-schema ``issues`` stream from a GitHub repository.

    Configuration resolves constructor-first (``token``, ``repository``)
    with a fallback to the ``BALT_GITHUB_*`` environment variables;
    missing values raise naming the variable. ``transport=`` swaps the
    default stdlib HTTP implementation for a canned-response fake in tests.
    """

    name = "github"

    def __init__(
        self,
        token: str | None = None,
        repository: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._token = token
        self._repository = repository
        self._transport = transport if transport is not None else _stdlib_transport
        self._by_name = {ISSUES_SPEC.name: ISSUES_SPEC}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(self._by_name.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        settings = GitHubSettings()
        token = self._token if self._token is not None else settings.token
        if not token:
            raise ValueError(
                f"no GitHub token: pass token=... to the constructor or set {_TOKEN_ENV}"
            )
        repository = self._repository if self._repository is not None else settings.repository
        if not repository:
            raise ValueError(
                f"no GitHub repository: pass repository=... to the constructor "
                f"or set {_REPOSITORY_ENV}"
            )
        if repository.count("/") != 1 or not all(repository.split("/")):
            raise ValueError(f"GitHub repository must be 'owner/repo', got {repository!r}")
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": _API_VERSION,
        }
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(spec, repository, headers, start, end)
        rows.sort(key=lambda row: (row["updated_at"], row["id"]))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _fetch_window(
        self,
        spec: StreamSpec,
        repository: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page through the window via ``Link: rel="next"`` until exhausted."""
        rows: list[dict[str, Any]] = []
        seen: set[int] = set()
        url = _page_url(repository, start, page=1)
        while True:
            try:
                response = self._transport(url, headers)
            except urllib.error.HTTPError as exc:
                raise _api_error(exc, url, _error_body(exc)) from exc
            except urllib.error.URLError as exc:
                raise ConnectionError(f"GitHub request to {url} failed: {exc.reason}") from exc
            page_rows, reached_end = _parse_page(spec, response.body, url, start, end, repository)
            for row in page_rows:
                if row["id"] not in seen:  # pages shift when issues update mid-run
                    seen.add(row["id"])
                    rows.append(row)
            if reached_end:  # ordering guarantees later pages are past the window
                return rows
            next_url = _link_next(response.link)
            if next_url is None:
                return rows
            url = next_url


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
    """Default transport: stdlib ``urllib``; HTTP/URL errors propagate to the caller."""
    request = urllib.request.Request(url, headers=dict(headers))
    with urllib.request.urlopen(request) as response:
        body = response.read()
        link = response.headers.get("Link")
    return TransportResponse(body=body, link=link)


def _page_url(repository: str, start: datetime, page: int) -> str:
    owner, _, repo = repository.partition("/")
    query = urllib.parse.urlencode(
        {
            "state": "all",
            "sort": "updated",
            "direction": "asc",
            "since": start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "per_page": str(_PER_PAGE),
            "page": str(page),
        }
    )
    quoted = "/".join(urllib.parse.quote(part, safe="") for part in (owner, repo))
    return f"{_BASE_URL}/repos/{quoted}/issues?{query}"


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
    repository: str,
) -> tuple[list[dict[str, Any]], bool]:
    """Decode one page: return ``(projected rows inside [start, end), reached end)``."""
    issues = _decode_issues(body, url)
    _require_declared_fields(spec, issues, url)
    rows: list[dict[str, Any]] = []
    reached_end = False
    for issue in issues:
        if "pull_request" in issue:
            continue  # GitHub's issues endpoints return pull requests too
        row = _project(spec, issue, url, repository)
        if row["updated_at"] >= end:
            reached_end = True  # ascending order: later issues only grow
        if start <= row["updated_at"] < end:
            rows.append(row)
    return rows, reached_end


def _decode_issues(body: bytes, url: str) -> list[dict[str, Any]]:
    try:
        data = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"GitHub API response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(data, list):
        raise ValueError(
            f"GitHub API response for {url} is not a JSON array of issues "
            f"(got {type(data).__name__})"
        )
    issues: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError(
                f"GitHub API response for {url} contains a non-object issue entry "
                f"({type(item).__name__})"
            )
        issues.append(cast(dict[str, Any], item))
    return issues


def _dig(issue: Mapping[str, Any], path: tuple[str, ...]) -> tuple[Any, bool]:
    """Walk a nested path; return ``(value, present)``.

    A null intermediate (e.g. ``"user": null``) is present with a null
    value; a missing key is absent.
    """
    node: Any = issue
    for key in path:
        if node is None:
            return None, True
        if not isinstance(node, Mapping) or key not in node:
            return None, False
        node = node[key]
    return node, True


def _require_declared_fields(spec: StreamSpec, issues: list[dict[str, Any]], url: str) -> None:
    """Raise before any batch if a declared field is absent from every issue of a page."""
    if not issues:
        return
    for column, path in _SOURCE_PATHS:
        if not any(_dig(issue, path)[1] for issue in issues):
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} missing from "
                f"GitHub response for {url}"
            )


def _parse_timestamp(spec: StreamSpec, column: str, value: Any, url: str) -> datetime:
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


def _pluck(value: Any, key: str) -> list[str]:
    """Keep each GitHub object-array item's ``key`` (label names, assignee logins)."""
    return [str(item[key]) for item in value if isinstance(item, dict) and key in item]


def _project(
    spec: StreamSpec, issue: Mapping[str, Any], url: str, repository: str
) -> dict[str, Any]:
    """Project one issue onto exactly the declared columns (undeclared fields dropped)."""
    row: dict[str, Any] = {}
    for column, path in _SOURCE_PATHS:
        value, present = _dig(issue, path)
        if column in _REQUIRED_COLUMNS:
            if not present or value is None:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {column!r} missing from "
                    f"GitHub response for {url}"
                )
        elif not present or value is None:
            row[column] = None  # record-level sparsity is not schema drift
            continue
        if column in _TIMESTAMP_COLUMNS:
            row[column] = _parse_timestamp(spec, column, value, url)
        elif column in _LIST_KEYS:
            row[column] = _pluck(value, _LIST_KEYS[column])
        elif column in _INT_COLUMNS:
            row[column] = int(value)
        else:
            row[column] = str(value)
    row["repository"] = repository
    row["event_date"] = row["updated_at"].date()  # derived UTC partition column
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


def _body_message(body: str) -> str:
    """The error body's ``message`` field, else a trimmed raw snippet."""
    try:
        data = json.loads(body)
    except ValueError:
        data = None
    if isinstance(data, dict):
        message = data.get("message")
        if isinstance(message, str):
            return message
    return body.strip()[:200]


def _api_error(exc: urllib.error.HTTPError, url: str, body: str) -> GitHubAPIError:
    message = _body_message(body)
    detail = f": {message}" if message else ""
    status = exc.code
    if status == 401:
        return GitHubAPIError(f"GitHub authentication failed (status 401) for {url}{detail}")
    if status == 403:
        return GitHubAPIError(
            f"GitHub request forbidden or rate-limited (status 403) for {url}{detail}"
        )
    if status == 404:
        return GitHubAPIError(f"GitHub not found (status 404) for {url}{detail}")
    if status == 422:
        return GitHubAPIError(f"GitHub validation failed (status 422) for {url}{detail}")
    return GitHubAPIError(f"GitHub API request failed (status {status}) for {url}{detail}")
