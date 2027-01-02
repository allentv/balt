"""Employment Hero HR source connector: fixed-schema, window-bounded streams over HTTP.

Endpoints (``https://api.employmenthero.com``):

- ``GET /api/v1/organisations/{organisation_id}/employees`` — windowed on
  ``updated_at`` (the employee object's only time field) with an
  ``updated_since = start − 1 second`` server-side pre-filter: the docs say
  "changed after this datetime" (exclusive), so the 1-second widening
  guarantees a record exactly at the window start is never lost server-side.
- ``GET /api/v1/organisations/{organisation_id}/leave_requests`` — windowed on
  the immutable ``created_at`` with ``submitted_from``/``submitted_to``
  ``YYYY-MM-DD`` pre-filters widened by one calendar day on each end (inclusive
  but coarse, and of unstated timezone).

Both pre-filters only narrow traffic: every record is re-checked against the
exact half-open ``[start, end)`` interval client-side. Neither endpoint
documents a sort, so pages (``page_index``/``item_per_page=100``) are fetched
sequentially until a page is empty or ``page_index`` exceeds the response's
``total_pages``, records seen twice are de-duplicated by ``id`` (later
window-time wins), and rows are sorted by ``(time field, id)`` before
10,000-row batches are emitted. The whole window is fetched before the first
batch is yielded, so a failed page can never emit partial results.

Authentication is the OAuth 2.0 refresh-token grant (Employment Hero
documents authorization-code + PKCE only — no client-credentials — so a
long-lived refresh token provisioned out of band is exchanged once per
``extract()`` at ``https://oauth.employmenthero.com/oauth2/token`` with query
``grant_type=refresh_token&refresh_token=…`` and form-encoded
``client_id``/``client_secret``; the access token is then sent as
``Authorization: Bearer`` on every data request). Configuration comes from
constructor arguments falling back to ``BALT_EMPLOYMENT_HERO_CLIENT_ID``,
``BALT_EMPLOYMENT_HERO_CLIENT_SECRET``, ``BALT_EMPLOYMENT_HERO_REFRESH_TOKEN``,
and ``BALT_EMPLOYMENT_HERO_ORGANISATION_ID``; nothing is hardcoded.

HTTP uses only the standard library behind an injectable ``transport=`` seam;
there is no third-party SDK and no optional extra. There is no in-process
retry: 429 responses raise an actionable error (endpoint, status, body, and
``Retry-After``) and the orchestrator re-runs the same window, which stays
idempotent.
"""

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.employment_hero.schemas import EMPLOYEES_SPEC, LEAVE_REQUESTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "EmploymentHeroAPIError",
    "EmploymentHeroConnector",
    "EmploymentHeroSettings",
    "EmploymentHeroStream",
    "Transport",
]

_CLIENT_ID_ENV = "BALT_EMPLOYMENT_HERO_CLIENT_ID"
_CLIENT_SECRET_ENV = "BALT_EMPLOYMENT_HERO_CLIENT_SECRET"
_REFRESH_TOKEN_ENV = "BALT_EMPLOYMENT_HERO_REFRESH_TOKEN"
_ORGANISATION_ID_ENV = "BALT_EMPLOYMENT_HERO_ORGANISATION_ID"
_ENV_PREFIX = "BALT_EMPLOYMENT_HERO_"
_BASE_URL = "https://api.employmenthero.com"
_TOKEN_URL = "https://oauth.employmenthero.com/oauth2/token"
_PAGE_SIZE = 100
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"


class EmploymentHeroSettings(BaseSettings):
    """Employment Hero OAuth configuration loaded from ``BALT_EMPLOYMENT_HERO_*``.

    ``EmploymentHeroSettings()`` reads the environment with no other arguments;
    the connector composes explicit constructor arguments on top (init values
    win over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix=_ENV_PREFIX)

    client_id: str = Field(
        min_length=1,
        description=(
            "OAuth application client id sent as form data to the refresh-token "
            f"grant at {_TOKEN_URL}; environment variable {_CLIENT_ID_ENV}."
        ),
    )
    client_secret: str = Field(
        min_length=1,
        description=(
            "OAuth application client secret sent as form data to the refresh-token "
            f"grant at {_TOKEN_URL}; environment variable {_CLIENT_SECRET_ENV}."
        ),
    )
    refresh_token: str = Field(
        min_length=1,
        description=(
            "Long-lived OAuth refresh token (provisioned once out of band via the "
            f"authorization-code + PKCE flow); environment variable {_REFRESH_TOKEN_ENV}."
        ),
    )
    organisation_id: str = Field(
        min_length=1,
        description=(
            "Organisation UUID in /v1/organisations/{organisation_id}/…; discover it "
            f"with GET /v1/organisations; environment variable {_ORGANISATION_ID_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS: dict[str, tuple[str, str, str]] = {
    "client_id": ("client id", "client_id", _CLIENT_ID_ENV),
    "client_secret": ("client secret", "client_secret", _CLIENT_SECRET_ENV),
    "refresh_token": ("refresh token", "refresh_token", _REFRESH_TOKEN_ENV),
    "organisation_id": ("organisation id", "organisation_id", _ORGANISATION_ID_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("configuration", "configuration", str(loc[-1]))
        )
        problems.append(
            f"no Employment Hero {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


class EmploymentHeroAPIError(Exception):
    """A non-2xx, non-auth Employment Hero response; carries status, endpoint, and detail."""


#: One synchronous HTTP round-trip: ``(method, url, headers, body) -> raw bytes``.
#: Non-2xx responses raise ``urllib.error.HTTPError``; connection-level failures
#: raise ``urllib.error.URLError`` — the connector translates both.
Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]


@dataclass(frozen=True, slots=True)
class EmploymentHeroStream:
    """Binds a declared stream spec to one HR endpoint and its window semantics.

    ``path`` is the endpoint segment under
    ``/api/v1/organisations/{organisation_id}/``; ``time_field`` is the record
    field the window is applied to; ``prefilter`` selects the server-side
    narrowing query parameters (never used for membership).
    """

    spec: StreamSpec
    path: str
    time_field: str
    prefilter: Literal["updated_since", "submitted_dates"]


_STREAMS = (
    EmploymentHeroStream(
        spec=EMPLOYEES_SPEC, path="employees", time_field="updated_at", prefilter="updated_since"
    ),
    EmploymentHeroStream(
        spec=LEAVE_REQUESTS_SPEC,
        path="leave_requests",
        time_field="created_at",
        prefilter="submitted_dates",
    ),
)


class EmploymentHeroConnector:
    """Extract the fixed-schema ``employees`` and ``leave_requests`` streams.

    Configuration resolves constructor-first (``client_id``, ``client_secret``,
    ``refresh_token``, ``organisation_id``) with a fallback to the
    ``BALT_EMPLOYMENT_HERO_*`` environment variables; missing values raise
    naming the variable. ``transport=`` swaps the default stdlib HTTP
    implementation for a canned-response fake in tests.
    """

    name = "employment_hero"

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
        organisation_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._refresh_token = refresh_token
        self._organisation_id = organisation_id
        self._transport = transport
        self._by_name = {definition.spec.name: definition for definition in _STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        client_id, client_secret, refresh_token, organisation_id = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        token = _fetch_token(transport, client_id, client_secret, refresh_token)
        start = window.start.astimezone(UTC)
        end = window.end.astimezone(UTC)
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        # The whole window is fetched before the first batch is yielded: a
        # failed page raises here and can never emit partial results.
        rows = self._fetch_window(definition, transport, organisation_id, headers, start, end)
        time_field = definition.time_field
        rows.sort(key=lambda row: (row[time_field], row["id"] or ""))
        return _batches(rows, definition.spec)

    def _resolve(self, stream: str) -> EmploymentHeroStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; empty constructor strings keep their
        # original failure semantics (credentials are required).
        overrides: dict[str, str] = {}
        for name, value in (
            ("client_id", self._client_id),
            ("client_secret", self._client_secret),
            ("refresh_token", self._refresh_token),
            ("organisation_id", self._organisation_id),
        ):
            if value is not None:
                overrides[name] = value
        try:
            settings = EmploymentHeroSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return (
            settings.client_id,
            settings.client_secret,
            settings.refresh_token,
            settings.organisation_id,
        )

    def _fetch_window(
        self,
        definition: EmploymentHeroStream,
        transport: Transport,
        organisation_id: str,
        headers: Mapping[str, str],
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        """Page through one endpoint until a documented terminal condition, then dedupe."""
        spec = definition.spec
        time_field = definition.time_field
        deduped: dict[str, tuple[datetime, dict[str, Any]]] = {}
        unkeyed: list[dict[str, Any]] = []  # records with a null/absent id cannot be deduped
        page = 1
        while True:
            url = _page_url(definition, organisation_id, page, start, end)
            raw = _send(transport, "GET", url, headers, None, "Employment Hero request to")
            payload = _decode(raw, url, "Employment Hero response")
            items, total_pages = _decode_envelope(payload, url)
            _require_declared_fields(spec, items, url)
            for record in items:
                time_value = _parse_timestamp(record.get(time_field), spec.name, time_field)
                if time_value is None or not (start <= time_value < end):
                    continue  # exact half-open re-check; the pre-filter never decides
                row = _project(spec, record, time_field, time_value)
                record_id = record.get("id")
                if isinstance(record_id, str) and record_id:
                    seen = deduped.get(record_id)
                    if seen is None or time_value > seen[0]:
                        deduped[record_id] = (time_value, row)  # later window-time wins
                else:
                    unkeyed.append(row)
            if not items:
                break  # documented terminal condition: an empty page
            if isinstance(total_pages, int) and page >= total_pages:
                break  # next page_index would exceed total_pages
            page += 1
        rows = [row for _time, row in deduped.values()]
        rows.extend(unkeyed)
        return rows


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    with urllib.request.urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


def _fetch_token(
    transport: Transport, client_id: str, client_secret: str, refresh_token: str
) -> str:
    """POST the refresh-token grant once per extraction; return the bearer token.

    Per the Employment Hero docs, ``grant_type``/``refresh_token`` travel as URL
    query parameters while ``client_id``/``client_secret`` are form-encoded body
    fields. The refreshed refresh token in the response is deliberately not
    persisted — the connector is stateless and the docs confirm the same refresh
    token remains usable.
    """
    query = urllib.parse.urlencode(
        {"grant_type": "refresh_token", "refresh_token": refresh_token}
    )
    url = f"{_TOKEN_URL}?{query}"
    body = urllib.parse.urlencode(
        {"client_id": client_id, "client_secret": client_secret}
    ).encode()
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    raw = _send(transport, "POST", url, headers, body, "Employment Hero token request to")
    payload = _decode(raw, url, "Employment Hero token response")
    if isinstance(payload, dict):
        token = payload.get("access_token")
        if isinstance(token, str) and token:
            return token
    raise ValueError(
        f"Employment Hero token response from {_TOKEN_URL} does not carry an access_token "
        f"(got {type(payload).__name__})"
    )


def _page_url(
    definition: EmploymentHeroStream, organisation_id: str, page: int, start: datetime, end: datetime
) -> str:
    """Build one page URL: documented server-side pre-filters plus offset pagination."""
    params: dict[str, Any] = {
        "page_index": str(page),
        "item_per_page": str(_PAGE_SIZE),
    }
    if definition.prefilter == "updated_since":
        # "changed after this datetime" is exclusive: widen by 1 second so a
        # record exactly at the window start is never filtered out server-side.
        params["updated_since"] = (start - timedelta(seconds=1)).isoformat()
    else:
        # submitted_from/to are inclusive YYYY-MM-DD of unstated timezone: widen
        # both ends by one calendar day; the client-side check stays exact.
        params["submitted_from"] = (start.date() - timedelta(days=1)).isoformat()
        params["submitted_to"] = (end.date() + timedelta(days=1)).isoformat()
    quoted_org = urllib.parse.quote(organisation_id, safe="")
    query = urllib.parse.urlencode(params)
    return f"{_BASE_URL}/api/v1/organisations/{quoted_org}/{definition.path}?{query}"


def _decode(raw: bytes, url: str, what: str) -> object:
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ValueError(
            f"{what} from {_endpoint(url)} is not valid JSON: {exc}"
        ) from exc


def _decode_envelope(payload: object, url: str) -> tuple[list[dict[str, Any]], Any]:
    """Unwrap ``data.items``/``data.total_pages``; raise naming the endpoint if absent."""
    endpoint = _endpoint(url)
    if not isinstance(payload, dict):
        raise ValueError(
            f"Employment Hero response from {endpoint} must be a JSON object, "
            f"got {type(payload).__name__}"
        )
    data = payload.get("data")
    if not isinstance(data, dict):
        raise ValueError(
            f"Employment Hero response from {endpoint} has no 'data' envelope object"
        )
    items = data.get("items")
    if not isinstance(items, list):
        raise ValueError(
            f"Employment Hero response from {endpoint} has no 'data.items' array"
        )
    records: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            raise ValueError(
                f"Employment Hero response from {endpoint} contains a non-object item "
                f"entry ({type(item).__name__})"
            )
        records.append(cast(dict[str, Any], item))
    return records, data.get("total_pages")


def _require_declared_fields(spec: StreamSpec, items: list[dict[str, Any]], url: str) -> None:
    """Raise before any batch if a declared column is absent from every record of a page."""
    if not items:
        return
    for field in spec.schema:
        if field.name == _EVENT_DATE:
            continue  # derived locally from the window time field
        if not any(field.name in record for record in items):
            raise ValueError(
                f"stream {spec.name!r}: declared column {field.name!r} missing from "
                f"Employment Hero response for {_endpoint(url)}"
            )


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime | None:
    """Parse a declared timestamp column to tz-aware UTC; ``null``/absent -> ``None``."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be an ISO 8601 string, "
            f"got {type(value).__name__}"
        )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} is not a valid ISO 8601 "
            f"timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _project(
    spec: StreamSpec, record: Mapping[str, Any], time_field: str, time_value: datetime
) -> dict[str, Any]:
    """Project one record onto exactly the declared columns (undeclared fields dropped)."""
    row: dict[str, Any] = {}
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            row[name] = time_value.date()  # derived UTC partition column
        elif name == time_field:
            row[name] = time_value
        else:
            row[name] = _coerce(field, record.get(name), spec.name)
    return row


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None  # JSON-absent ≡ SQL NULL (page-level presence was already checked)
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        return _parse_timestamp(value, stream, field.name)
    if pa.types.is_string(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a string, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_boolean(field_type):
        if not isinstance(value, bool):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a boolean, "
                f"got {type(value).__name__}"
            )
        return value
    if pa.types.is_floating(field_type):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not numeric: {value!r}"
            )
        return float(value)
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for offset in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=spec.schema)


def _endpoint(url: str) -> str:
    """The URL without its query string (error messages must never leak the refresh token)."""
    return url.split("?", 1)[0]


def _send(
    transport: Transport,
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    label: str,
) -> bytes:
    """One transport call with Employment Hero-aware error translation (no retries)."""
    endpoint = _endpoint(url)
    try:
        return transport(method, url, headers, body)
    except urllib.error.HTTPError as exc:
        message = f"{label} {endpoint} failed with HTTP {exc.code} {exc.reason}"
        detail = _error_detail(exc)
        if detail:
            message = f"{message}: {detail}"
        if exc.code in (401, 403):
            raise PermissionError(
                f"{message}; usual causes are a revoked or rotated refresh token or "
                "missing scopes on the OAuth application"
            ) from exc
        raise EmploymentHeroAPIError(message) from exc
    except urllib.error.URLError as exc:
        raise ConnectionError(f"{label} {endpoint} could not be reached: {exc.reason}") from exc


def _error_detail(exc: urllib.error.HTTPError) -> str:
    """The API's ``error``/``errors`` body detail plus ``Retry-After`` on 429, else a snippet."""
    try:
        raw = exc.read()
    except Exception:  # a drained/absent body still yields an actionable error
        raw = b""
    parts: list[str] = []
    snippet = raw.decode("utf-8", errors="replace").strip()[:200]
    if raw:
        try:
            payload = json.loads(raw)
        except ValueError:
            payload = None
        if isinstance(payload, dict):
            error = payload.get("error")
            if isinstance(error, str) and error:
                parts.append(error)
            errors = payload.get("errors")
            if isinstance(errors, list):
                for entry in errors:
                    text = entry if isinstance(entry, str) else None
                    if isinstance(entry, dict):
                        message = entry.get("message") or entry.get("detail")
                        text = message if isinstance(message, str) else None
                    if text:
                        parts.append(text)
        if not parts:
            parts.append(snippet)
    if exc.code == 429:
        retry_after = None
        if exc.headers is not None:
            retry_after = exc.headers.get("Retry-After")
        if retry_after:
            parts.append(f"Retry-After: {retry_after}")
    return "; ".join(parts)
