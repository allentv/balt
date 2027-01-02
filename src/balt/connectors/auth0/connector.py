"""Auth0 source connector: window-bounded streams over the Management API.

Endpoints: ``GET https://<domain>/api/v2/users`` and
``GET https://<domain>/api/v2/logs`` with an ``include_totals``-free plain
JSON array response, a server-side Lucene range pre-filter
(``q=created_at:[<start> TO <end>]``, ``q=date:[…]``), ``sort=<time>:1``
ascending offset pagination (``per_page=100``, ``search_engine=v3`` for
``users``), and a 1,000-result search cap. When pagination would push past
that cap, the window is split at its midpoint and each half is re-queried
from page 0, so every record in the window is still emitted exactly once.
Every returned record is re-checked against the exact half-open
``[start, end)`` interval client-side, independently of the server's
boundary inclusiveness.

Authentication is the OAuth2 client-credentials grant:
``POST https://<domain>/oauth/token`` with ``grant_type=client_credentials``,
the client id/secret, and ``audience=https://<domain>/api/v2/``; the
resulting token is sent as ``Authorization: Bearer`` on every data request.
The tenant domain and credentials come from constructor arguments falling
back to the ``BALT_AUTH0_DOMAIN``, ``BALT_AUTH0_CLIENT_ID``, and
``BALT_AUTH0_CLIENT_SECRET`` environment variables; nothing is hardcoded.

HTTP uses only the standard library (core stays pyarrow + pydantic-settings)
behind an injectable ``transport=`` seam. Rate limits (HTTP 429) surface the
API's rate-limit headers and are never retried in-process — the orchestrator
re-runs the same window, which stays idempotent.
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
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.auth0.schemas import LOGS_SPEC, USERS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "Auth0APIError",
    "Auth0Connector",
    "Auth0Settings",
    "Auth0Stream",
    "Transport",
]

_ENV_PREFIX = "BALT_AUTH0_"
_DOMAIN_ENV = _ENV_PREFIX + "DOMAIN"
_CLIENT_ID_ENV = _ENV_PREFIX + "CLIENT_ID"
_CLIENT_SECRET_ENV = _ENV_PREFIX + "CLIENT_SECRET"
_PER_PAGE = 100
_SEARCH_CAP = 1_000  # both endpoints reject offset pagination past 1000 results
_MAX_SPLIT_DEPTH = 32
_BATCH_ROWS = 10_000
_CAP_MESSAGE = "page through the first 1000 records"
_EVENT_DATE = "event_date"

#: One HTTP round-trip: ``(method, url, headers, body) -> response bytes``.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level
#: failures raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]


class Auth0Settings(BaseSettings):
    """Environment configuration for the Auth0 connector.

    ``Auth0Settings()`` reads the ``BALT_AUTH0_*`` variables with no other
    arguments; the connector composes explicit constructor arguments on top
    (init values win over the environment). Every field description names its
    exact environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    domain: str = Field(
        min_length=1,
        description=(
            "Auth0 tenant domain (e.g. acme.auth0.com); environment variable "
            f"{_DOMAIN_ENV}."
        ),
    )
    client_id: str = Field(
        min_length=1,
        description=(
            "OAuth2 client-credentials client id sent to POST https://<domain>/oauth/token; "
            f"environment variable {_CLIENT_ID_ENV}."
        ),
    )
    client_secret: str = Field(
        min_length=1,
        description=(
            "OAuth2 client-credentials client secret sent to POST https://<domain>/oauth/token; "
            f"environment variable {_CLIENT_SECRET_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "domain": ("tenant domain", "domain", _DOMAIN_ENV),
    "client_id": ("client id", "client_id", _CLIENT_ID_ENV),
    "client_secret": ("client secret", "client_secret", _CLIENT_SECRET_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Auth0 {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


class Auth0APIError(Exception):
    """A failed Auth0 response; carries status, endpoint, and body snippet."""


@dataclass(frozen=True, slots=True)
class Auth0Stream:
    """Binds a declared stream spec to its Management API endpoint.

    ``time_field`` is the immutable window field, ``id_field`` the deterministic
    tiebreaker, and ``search_engine`` adds the documented ``search_engine=v3``
    parameter (users endpoint only).
    """

    spec: StreamSpec
    endpoint: str
    time_field: str
    id_field: str
    search_engine: bool = False


_DEFAULT_STREAMS: tuple[Auth0Stream, ...] = (
    Auth0Stream(
        spec=USERS_SPEC, endpoint="users", time_field="created_at", id_field="user_id",
        search_engine=True,
    ),
    Auth0Stream(
        spec=LOGS_SPEC, endpoint="logs", time_field="date", id_field="log_id",
    ),
)


class Auth0Connector:
    """Extract the fixed-schema ``users`` and ``logs`` streams from Auth0.

    Configuration resolves constructor-first (``domain``, ``client_id``,
    ``client_secret``) with a fallback to the ``BALT_AUTH0_*`` environment
    variables; missing values raise naming the variable. ``transport=`` swaps
    the default stdlib HTTP implementation for a canned-response fake in
    tests.
    """

    name = "auth0"

    def __init__(
        self,
        domain: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._domain = domain
        self._client_id = client_id
        self._client_secret = client_secret
        self._transport: Transport = transport if transport is not None else _stdlib_transport
        self._by_name = {definition.spec.name: definition for definition in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._by_name.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        domain, client_id, client_secret = self._config()
        token = _fetch_token(self._transport, domain, client_id, client_secret)
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(definition, domain, headers, start, end, depth=0)
        rows.sort(key=lambda row: (row[definition.time_field], row[definition.id_field]))
        return _batches(rows, definition.spec)

    def _resolve(self, stream: str) -> Auth0Stream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; empty constructor strings keep their
        # original fall-through (domain) or failure (credentials) semantics.
        overrides: dict[str, str] = {}
        if self._domain:
            overrides["domain"] = self._domain
        if self._client_id is not None:
            overrides["client_id"] = self._client_id
        if self._client_secret is not None:
            overrides["client_secret"] = self._client_secret
        try:
            settings = Auth0Settings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return (
            _normalize_domain(settings.domain),
            settings.client_id,
            settings.client_secret,
        )

    def _fetch_window(
        self,
        definition: Auth0Stream,
        domain: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Page through one time range, splitting it if the search cap is hit."""
        rows: list[dict[str, Any]] = []
        page = 0
        while True:
            if (page + 1) * _PER_PAGE > _SEARCH_CAP:
                return self._split_window(definition, domain, headers, start, end, depth=depth)
            url = _page_url(domain, definition, start, end, page)
            try:
                raw = self._transport("GET", url, headers, None)
            except urllib.error.HTTPError as exc:
                body = _error_body(exc)
                if exc.code == 400 and _CAP_MESSAGE in body.lower():
                    # Reactive recovery: the server rejected the deep page.
                    return self._split_window(definition, domain, headers, start, end, depth=depth)
                raise _api_error(exc, url, body) from exc
            except urllib.error.URLError as exc:
                raise ConnectionError(
                    f"Auth0 request to {url} could not be reached: {exc.reason}"
                ) from exc
            records, page_rows = _parse_page(definition, raw, url, start, end)
            rows.extend(page_rows)
            if len(records) < _PER_PAGE:
                return rows  # short page: no further records to page through
            page += 1

    def _split_window(
        self,
        definition: Auth0Stream,
        domain: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
        *,
        depth: int,
    ) -> list[dict[str, Any]]:
        """Recover from the 1,000-result cap: split the range, re-query halves from page 0.

        Sub-windows are half-open and client-side filtering is exact, so each
        record lands in exactly one half; results merge in ``(time, id)`` order
        in ``extract``.
        """
        if depth >= _MAX_SPLIT_DEPTH:
            raise Auth0APIError(
                f"Auth0 1,000-result search cap hit at split depth {depth} for "
                f"{domain!r}; window {start.isoformat()}..{end.isoformat()} holds more "
                "records than can be fetched even after repeated time splits"
            )
        mid = start + (end - start) / 2
        if mid <= start or mid >= end:
            raise Auth0APIError(
                f"Auth0 1,000-result search cap hit for a window too small to split: "
                f"{start.isoformat()}..{end.isoformat()}"
            )
        left = self._fetch_window(definition, domain, headers, start, mid, depth=depth + 1)
        right = self._fetch_window(definition, domain, headers, mid, end, depth=depth + 1)
        return left + right


def _normalize_domain(domain: str) -> str:
    """Reduce any tenant URL to the bare host: no scheme, no trailing slash."""
    normalized = domain.strip()
    if "://" in normalized:
        normalized = normalized.split("://", 1)[1]
    return normalized.strip("/")


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    with urllib.request.urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


def _fetch_token(
    transport: Transport, domain: str, client_id: str, client_secret: str
) -> str:
    """POST the client-credentials grant once per extract(); return the bearer token."""
    url = f"https://{domain}/oauth/token"
    body = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "audience": f"https://{domain}/api/v2/",
        }
    ).encode()
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Accept": "application/json",
    }
    raw = _send(transport, "POST", url, headers, body)
    payload = _decode(raw, url, "Auth0 token response")
    if isinstance(payload, dict):
        token = payload.get("access_token")
        if isinstance(token, str) and token:
            return token
    raise ValueError(
        f"Auth0 token response from {url} does not carry a non-empty access_token "
        f"(got {type(payload).__name__})"
    )


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
) -> bytes:
    """One transport call with Auth0-aware error translation."""
    try:
        return transport(method, url, headers, body)
    except urllib.error.HTTPError as exc:
        raise _api_error(exc, url, _error_body(exc)) from exc
    except urllib.error.URLError as exc:
        raise ConnectionError(f"Auth0 request to {url} could not be reached: {exc.reason}") from exc


def _page_url(
    domain: str, definition: Auth0Stream, start: datetime, end: datetime, page: int
) -> str:
    """Build one page URL: Lucene range pre-filter, ascending sort, offset page."""
    query = urllib.parse.urlencode(
        {
            "q": f"{definition.time_field}:[{_fmt_bound(start)} TO {_fmt_bound(end)}]",
            "sort": f"{definition.time_field}:1",
            "per_page": str(_PER_PAGE),
            "page": str(page),
            **({"search_engine": "v3"} if definition.search_engine else {}),
        }
    )
    return f"https://{domain}/api/v2/{definition.endpoint}?{query}"


def _fmt_bound(value: datetime) -> str:
    """ISO-8601 UTC instant with a ``Z`` suffix (server pre-filter bound only)."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _parse_page(
    definition: Auth0Stream,
    body: bytes,
    url: str,
    start: datetime,
    end: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Decode one page: return ``(raw records, projected rows inside [start, end))``."""
    records = _decode_records(body, url)
    _require_declared_fields(definition, records, url)
    rows: list[dict[str, Any]] = []
    for record in records:
        when = _parse_time(definition, record, definition.time_field)
        if when is None or not (start <= when < end):
            continue  # exact half-open filtering, independent of API inclusiveness
        rows.append(_project(definition, record, when))
    return records, rows


def _decode(body: bytes, url: str, what: str) -> object:
    """Decode one JSON response body, failing naming what and where."""
    try:
        return json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{what} from {url} is not valid JSON: {exc}") from exc


def _decode_records(body: bytes, url: str) -> list[dict[str, Any]]:
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Auth0 API response for {url} is not valid JSON: {exc}") from exc
    if not isinstance(data, list):
        raise ValueError(
            f"Auth0 API response for {url} is not a JSON array of records "
            f"(got {type(data).__name__})"
        )
    records: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError(
                f"Auth0 API response for {url} contains a non-object record entry "
                f"({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records


def _require_declared_fields(
    definition: Auth0Stream, records: list[dict[str, Any]], url: str
) -> None:
    """Raise before any batch if a declared field is absent from every record of a page.

    ``event_date`` is derived locally, so it is never expected from the source.
    """
    if not records:
        return
    for field in definition.spec.schema:
        if field.name == _EVENT_DATE:
            continue
        if not any(field.name in record for record in records):
            raise ValueError(
                f"stream {definition.spec.name!r}: declared field {field.name!r} missing from "
                f"Auth0 response for {url}"
            )


def _parse_time(definition: Auth0Stream, record: Mapping[str, Any], column: str) -> datetime | None:
    """Parse the stream's window time field; null/absent excludes the record."""
    value = record.get(column)
    if value is None:
        return None  # SQL NULL semantics: never invent a window time
    return _parse_timestamp(column, value, definition.spec.name)


def _parse_timestamp(column: str, value: Any, stream: str) -> datetime:
    """Parse an ISO-8601 value to a tz-aware UTC datetime, failing naming stream/column."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be an ISO-8601 string, "
            f"got {type(value).__name__}"
        )
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} is not a valid ISO-8601 timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _project(
    definition: Auth0Stream, record: Mapping[str, Any], when: datetime
) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    spec = definition.spec
    row: dict[str, Any] = {}
    for field in spec.schema:
        if field.name == _EVENT_DATE:
            row[field.name] = when.date()  # derived UTC partition column
        elif field.name == definition.time_field:
            row[field.name] = when
        else:
            # JSON-absent ≡ SQL NULL (the page-level presence check above already
            # rejected columns missing from *every* record).
            row[field.name] = _coerce(field, record.get(field.name), spec.name)
    return row


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        return _parse_timestamp(field.name, value, stream)
    if pa.types.is_boolean(field_type):
        if not isinstance(value, bool):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a boolean, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_integer(field_type):
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be an integer, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_string(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a string, "
                f"got {type(value).__name__}"
            )
        return value
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _error_body(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        return ""
    return raw.decode("utf-8", errors="replace")


def _rate_limit_headers(exc: urllib.error.HTTPError) -> str:
    """Surface the API's rate-limit headers verbatim for the actionable 429."""
    headers = exc.headers
    parts = []
    for name in ("x-ratelimit-limit", "x-ratelimit-remaining", "x-ratelimit-reset"):
        value = headers.get(name) if headers is not None else None
        parts.append(f"{name}={value if value is not None else 'unavailable'}")
    return ", ".join(parts)


def _api_error(exc: urllib.error.HTTPError, url: str, body: str) -> Auth0APIError:
    snippet = body.strip()[:200]
    detail = f": {snippet}" if snippet else ""
    if exc.code == 429:
        return Auth0APIError(
            f"Auth0 rate limited (status 429) for {url}{detail} "
            f"({_rate_limit_headers(exc)}); not retried in-process — rerun the same window"
        )
    if exc.code in (401, 403):
        if "/oauth/token" in url:
            hint = f"; verify {_CLIENT_ID_ENV} and {_CLIENT_SECRET_ENV}"
        else:
            hint = "; verify the read:users/read:logs scopes and the client secret"
        return Auth0APIError(
            f"Auth0 authentication failed (status {exc.code}) for {url}{detail}{hint}"
        )
    return Auth0APIError(f"Auth0 API request failed (status {exc.code}) for {url}{detail}")
