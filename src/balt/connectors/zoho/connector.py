"""Zoho source connector: window-bounded module records over the V8 criteria search API.

Extracts records from ``GET {api_domain}/crm/v8/{module_api_name}/search`` with
a criteria string that binds the configured date field (``Modified_Time`` by
default, ``Created_Time`` when selected) to the ``ExtractWindow`` bounds as
second-precision ISO 8601 literals — ``greater_equal`` on the floored start and
``less_than`` on the ceiled end, so the server can only over-select — and the
client re-checks every record's parsed timestamp against the exact half-open
``[start, end)`` interval while rows are built. Literals are UTC ``+00:00``
values percent-encoded inside the percent-encoded criteria (``%3A`` for ``:``,
``%2B`` for ``+``); ``approved=both`` and ``converted=both`` keep unapproved
and converted records from being hidden by their documented defaults, and
``per_page=200``/``page`` paginate until a short page (or a 204 no-content
response) ends the search.

Zoho caps a single criteria search at 2,000 records (``400 LIMIT_REACHED``);
when any page hits that cap the sub-window is bisected at its whole-second
midpoint and each half is searched recursively, so dense windows extract
completely instead of truncating — a sub-window that can no longer shrink
raises an actionable error. Records are deduplicated by ``id`` across pages and
sub-windows and sorted by ``(date field, id)`` ascending so reruns of an
unchanged window are deterministic.

The API host comes from the constructor's ``api_domain`` argument or the
``BALT_ZOHO_API_DOMAIN`` environment variable (default
``https://www.zohoapis.com``; EU/IN/AU/JP/SA/CN accounts use their regional
``www.zohoapis.<tld>`` domain) and the token from ``access_token`` or
``BALT_ZOHO_ACCESS_TOKEN``, loaded through the ``ZohoSettings`` ``BaseSettings``
class; every request sends ``Authorization: Zoho-oauthtoken <token>``. OAuth
token acquisition (the per-DC accounts-server flows) happens outside the
connector and tokens are never hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. Projection follows the ``stream-schema-projection``
capability: only declared columns are read, undeclared response fields are
dropped, and a declared field missing from a successful response raises before
any batch is emitted.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.zoho.schemas import records_stream_spec
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "Transport",
    "ZohoApiError",
    "ZohoConnector",
    "ZohoSettings",
    "ZohoStream",
]

_API_DOMAIN_ENV = "BALT_ZOHO_API_DOMAIN"
_TOKEN_ENV = "BALT_ZOHO_ACCESS_TOKEN"
_DEFAULT_API_DOMAIN = "https://www.zohoapis.com"
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"
_DATE_FIELDS = ("Modified_Time", "Created_Time")
_PER_PAGE = 200
_SEARCH_CAP = 2_000
# Declared column -> Zoho field name; projection reads only these.
_RECORD_FIELDS = {"id": "Id", "created_time": "Created_Time", "modified_time": "Modified_Time"}
_DATE_FIELD_COLUMNS = {"Modified_Time": "modified_time", "Created_Time": "created_time"}
# Safe module API identifier (design decision 6): interpolated into the path.
_MODULE_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]*")


class ZohoSettings(BaseSettings):
    """Environment configuration for the Zoho connector, loaded from ``BALT_ZOHO_*``.

    ``ZohoSettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_ZOHO_")

    api_domain: str = Field(
        default=_DEFAULT_API_DOMAIN,
        min_length=1,
        description=(
            "Zoho CRM API datacenter domain the search endpoint is called on, e.g. "
            "https://www.zohoapis.eu for EU accounts "
            f"(environment variable: {_API_DOMAIN_ENV}; default: {_DEFAULT_API_DOMAIN})."
        ),
    )
    access_token: str = Field(
        min_length=1,
        description=(
            "Zoho OAuth access token sent as 'Authorization: Zoho-oauthtoken <token>' "
            f"on every request (environment variable: {_TOKEN_ENV})."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "api_domain": ("API domain", "api_domain", _API_DOMAIN_ENV),
    "access_token": ("access token", "access_token", _TOKEN_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(str(loc[-1]), ("settings", "settings", str(loc[-1])))
        problems.append(f"no Zoho {label}: pass {ctor}=... to the constructor or set {env_var}")
    return ValueError("; ".join(problems))


Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, body)``."""


class ZohoApiError(Exception):
    """A Zoho error body (``code`` + ``message``) from a failed search."""


@dataclass(frozen=True, slots=True)
class ZohoStream:
    """Binds a declared stream schema to one Zoho module API name."""

    spec: StreamSpec
    module_name: str


class ZohoConnector:
    """Extract window-bounded record streams from the Zoho CRM search API.

    Each stream is one entry of ``modules={"<stream-name>": "<module API name>"}``;
    stream names double as dataset names, so callers choose readable ones.
    API domain and access token come from the constructor, falling back to
    ``BALT_ZOHO_API_DOMAIN``/``BALT_ZOHO_ACCESS_TOKEN``, and the window is
    bound to ``date_field`` (``Modified_Time`` by default).
    """

    name = "zoho"

    def __init__(
        self,
        modules: Mapping[str, str],
        *,
        api_domain: str | None = None,
        access_token: str | None = None,
        date_field: str = "Modified_Time",
        transport: Transport | None = None,
    ) -> None:
        if date_field not in _DATE_FIELDS:
            raise ValueError(
                f"invalid Zoho date field {date_field!r}: expected 'Created_Time' "
                "or 'Modified_Time'"
            )
        self._api_domain = api_domain
        self._access_token = access_token
        self._date_field = date_field
        self._transport = transport
        self._bindings = {
            stream_name: ZohoStream(
                spec=records_stream_spec(stream_name),
                module_name=_module_api_name(module),
            )
            for stream_name, module in modules.items()
        }

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._bindings.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        api_domain, token = self._config()
        transport = _urllib_transport if self._transport is None else self._transport
        headers = {"Accept": "application/json", "Authorization": f"Zoho-oauthtoken {token}"}
        # Fetch every page and sub-window, then project and filter — errors on
        # any search or on the payload shape raise before a batch is built.
        records = _fetch_records(
            transport, api_domain, headers, definition, self._date_field, window
        )
        rows = _project(records, definition, window, self._date_field)
        return iter(_batches(rows, definition.spec.schema))

    def _resolve(self, stream: str) -> ZohoStream:
        try:
            return self._bindings[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._bindings)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None falls through to the environment.
        overrides: dict[str, str] = {}
        if self._api_domain is not None:
            overrides["api_domain"] = self._api_domain
        if self._access_token is not None:
            overrides["access_token"] = self._access_token
        try:
            settings = ZohoSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.api_domain.rstrip("/"), settings.access_token


def _module_api_name(name: str) -> str:
    """Validate a module API name before it is interpolated into the request path."""
    if _MODULE_NAME.fullmatch(name) is None:
        raise ValueError(
            f"invalid Zoho module name {name!r}: expected an identifier like "
            "'Leads' or 'My_Custom_Module'"
        )
    return name


def _urllib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """Default transport: stdlib urllib GET; HTTP error statuses come back as data."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def _fetch_records(
    transport: Transport,
    api_domain: str,
    headers: Mapping[str, str],
    definition: ZohoStream,
    date_field: str,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch every page of every (sub-)window for the requested bounds.

    Search literals are second-precision, so the initial sub-window is the
    requested bounds floored/ceiled to whole seconds — a widening that the
    exact ``[start, end)`` re-check in ``_project`` restores afterwards.
    """
    start = window.start.astimezone(UTC).replace(microsecond=0)
    end = window.end.astimezone(UTC)
    if end.microsecond:
        end = end.replace(microsecond=0) + timedelta(seconds=1)
    records: list[dict[str, Any]] = []
    _collect(transport, api_domain, headers, definition, date_field, start, end, records)
    return records


def _collect(
    transport: Transport,
    api_domain: str,
    headers: Mapping[str, str],
    definition: ZohoStream,
    date_field: str,
    start: datetime,
    end: datetime,
    records: list[dict[str, Any]],
) -> None:
    """Fetch one whole-second sub-window: page until done, or bisect at the cap.

    A page answering ``400 LIMIT_REACHED`` means the sub-window matched more
    than the 2,000-record search cap; the sub-window is split at its
    whole-second midpoint into gap-free half-open halves that are searched
    recursively. A sub-window of at most one second can no longer shrink, so
    it raises an actionable error instead of emitting a truncated stream.
    """
    page = 1
    while True:
        url = _search_url(api_domain, definition.module_name, date_field, start, end, page)
        status, body = _request(transport, url, headers)
        if status == 400 and _failure_code(body) == "LIMIT_REACHED":
            if end - start <= timedelta(seconds=1):
                raise ValueError(
                    f"stream {definition.spec.name!r}: the search for sub-window "
                    f"[{_literal(start)}, {_literal(end)}) hit Zoho's {_SEARCH_CAP:,}-record "
                    "cap but spans at most one second, so it cannot be split further; "
                    "extract a narrower window (or slice the day finer) and retry"
                )
            mid = start + (end - start) // 2
            _collect(transport, api_domain, headers, definition, date_field, start, mid, records)
            _collect(transport, api_domain, headers, definition, date_field, mid, end, records)
            return
        if not 200 <= status < 300:
            raise _api_error(status, body, url)
        if status == 204:  # documented no-content response: zero matches
            return
        payload = _payload(body, url)
        data = payload.get("data")
        if not isinstance(data, list) or not all(isinstance(record, dict) for record in data):
            raise ValueError(
                f"zoho search response from {url} must carry a 'data' list of objects"
            )
        records.extend(data)
        if len(data) < _PER_PAGE:  # short page: the search is complete
            return
        page += 1


def _search_url(
    api_domain: str,
    module: str,
    date_field: str,
    start: datetime,
    end: datetime,
    page: int,
) -> str:
    """One criteria-search URL: window comparators plus pagination/state params.

    ``urlencode`` percent-encodes the whole criteria exactly once — colons to
    ``%3A``, the literal ``+00:00`` offsets to ``%2B00:00`` (a raw ``+`` would
    decode as a space), parentheses to ``%28``/``%29`` — matching the
    documented encoding for search values.
    """
    criteria = (
        f"(({date_field}:greater_equal:{_literal(start)})"
        f"and({date_field}:less_than:{_literal(end)}))"
    )
    query = urllib.parse.urlencode(
        {
            "criteria": criteria,
            "per_page": str(_PER_PAGE),
            "page": str(page),
            "sort_by": date_field,
            "sort_order": "asc",
            "approved": "both",
            "converted": "both",
        }
    )
    return f"{api_domain}/crm/v8/{module}/search?{query}"


def _literal(moment: datetime) -> str:
    """Format a whole-second window bound as a UTC ISO 8601 criteria value."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S+00:00")


def _request(transport: Transport, url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """One transport call; transport failures become actionable connection errors."""
    try:
        return transport(url, headers)
    except urllib.error.URLError as exc:
        raise ConnectionError(f"zoho search {url} could not be reached: {exc.reason}") from exc


def _failure_code(body: bytes) -> str | None:
    """The ``code`` of a Zoho JSON error body, or ``None`` when there is none."""
    try:
        parsed = json.loads(body)
    except ValueError:
        return None
    if isinstance(parsed, dict):
        code = parsed.get("code")
        if isinstance(code, str):
            return code
    return None


def _api_error(status: int, body: bytes, url: str) -> Exception:
    """Translate a failed response: Zoho reports errors as JSON ``code`` + ``message``."""
    try:
        payload = json.loads(body)
    except ValueError:
        payload = None
    if isinstance(payload, dict) and isinstance(payload.get("code"), str):
        code = payload["code"]
        reason = payload.get("message", "")
        return ZohoApiError(f"zoho search {url} failed with HTTP {status}: {code}: {reason}")
    message = f"zoho search {url} failed with HTTP {status}"
    detail = body.decode("utf-8", errors="replace").strip()
    if detail:
        message = f"{message}: {detail[:300]}"
    return RuntimeError(message)


def _payload(body: bytes, url: str) -> dict[str, Any]:
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"zoho search response from {url} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"zoho search response from {url} must be a JSON object, "
            f"got {type(parsed).__name__}"
        )
    return parsed


def _project(
    records: list[dict[str, Any]],
    definition: ZohoStream,
    window: ExtractWindow,
    date_field: str,
) -> list[dict[str, Any]]:
    """Project declared columns, dedupe by id, filter to ``[start, end)``, sort.

    The ``(date field, id)`` sort restores a total order: the server's
    single-field ``sort_by`` leaves timestamp ties unordered, and duplicates
    returned by more than one page or sub-window collapse to their first
    occurrence.
    """
    spec = definition.spec
    event_column = _DATE_FIELD_COLUMNS[date_field]
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for record in records:
        row: dict[str, Any] = {}
        for field in spec.schema:
            if field.name == _EVENT_DATE:
                continue  # derived below from the configured date field
            source = _RECORD_FIELDS[field.name]
            if source not in record:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {field.name!r} missing from the "
                    "response; the source schema has drifted (field dropped or renamed?)"
                )
            value = record[source]
            if pa.types.is_timestamp(field.type):
                row[field.name] = _timestamp(field.name, value, spec.name)
            elif isinstance(value, str):
                row[field.name] = value
            else:
                row[field.name] = str(value)  # the API's numeric record id normalized
        if row["id"] in seen:
            continue  # first occurrence wins across pages and sub-windows
        seen.add(row["id"])
        event = row[event_column]
        if event < window.start or event >= window.end:
            continue  # half-open [start, end): keep == start, drop == end
        row[_EVENT_DATE] = event.date()
        rows.append(row)
    rows.sort(key=lambda row: (row[event_column], row["id"]))
    return rows


def _timestamp(column: str, value: Any, stream: str) -> datetime:
    """Parse one Zoho ISO 8601 timestamp (with offset) to a UTC datetime."""
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be an ISO 8601 timestamp string, "
            f"got {value!r}"
        )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable timestamp {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _batches(rows: list[dict[str, Any]], schema: pa.Schema) -> list[pa.RecordBatch]:
    return [
        pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=schema)
        for offset in range(0, len(rows), _BATCH_ROWS)
    ]
