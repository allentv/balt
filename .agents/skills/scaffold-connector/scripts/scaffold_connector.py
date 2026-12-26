#!/usr/bin/env python3
"""Scaffold a new balt connector package following the AGENTS.md house pattern.

Generates seven files: the five-file package layout (``__init__.py``,
``schemas.py``, ``connector.py``, ``README.md``, ``CHANGELOG.md``) under
``src/balt/connectors/<module>/``, the five-case test skeleton in
``tests/test_<module>_connector.py``, and the contract-gate registration
module ``tests/contract_cases/<module>.py`` (declaring ``CONNECTOR_NAME`` and
``factory`` — dropping it in is the entire registration; no shared file is
edited). For ``--kind sdk`` it also prints the ``pyproject.toml``
extra/``all``/``dev`` lines, the one shared-file snippet (pyproject stays
coordinator-owned).

Name derivation rules
---------------------
The input is a lowercase kebab-case name matching ``[a-z][a-z0-9-]*`` with no
adjacent or trailing hyphens. Given the input, every generated name follows:

========  ==========================  =======================
input     app-store-connect          onesignal
module    app_store_connect          onesignal
class     AppStoreConnectConnector   OnesignalConnector
env       BALT_APP_STORE_CONNECT_*   BALT_ONESIGNAL_*
test      tests/test_app_store_connect_connector.py
case      tests/contract_cases/app_store_connect.py
========  ==========================  =======================

* module   = the name with every ``-`` replaced by ``_``.
* class    = each hyphen-separated segment capitalized, with ``Connector``
  appended (``onesignal`` -> ``OnesignalConnector``).
* env vars = ``BALT_`` + the name upper-cased (``-`` -> ``_``) + ``_`` +
  the field name, loaded by a pydantic-settings ``BaseSettings`` class.
* test     = ``tests/test_<module>_connector.py``.
* case     = ``tests/contract_cases/<module>.py`` — the contract gate
  auto-discovers every module there declaring ``CONNECTOR_NAME`` (the exact
  class name) and ``factory``; no shared-file edit is ever needed.

Import-safety contract
----------------------
Generated modules NEVER raise at import time: the contract gate
(``tests/test_connector_contract_gate.py``) imports every module under
``src/balt``, and the contract-case modules under ``tests/contract_cases/`` —
a module-level failure would break the whole test session. All failure
happens at call time instead — an unfilled ``extract()`` raises
``NotImplementedError`` (and ``--kind sdk`` requires a constructor ``streams=``
argument), so the gate fails loudly but each failure stays scoped to this one
connector.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from string import Template

NAME_RE = re.compile(r"[a-z][a-z0-9-]*\Z")

CONTRACT_CASES_DIR = "tests/contract_cases"
PYPROJECT_FILE = "pyproject.toml"


@dataclass(frozen=True)
class Names:
    """Names derived from one validated kebab-case connector name."""

    name: str  # app-store-connect
    module: str  # app_store_connect
    pascal: str  # AppStoreConnect (segments capitalized, no suffix)
    env: str  # BALT_APP_STORE_CONNECT_ (trailing underscore)

    @property
    def connector_cls(self) -> str:
        """The connector class name (``pascal`` + ``Connector``)."""
        return self.pascal + "Connector"

    @property
    def extra(self) -> str:
        """The optional-extra name for ``--kind sdk`` (same as the module)."""
        return self.module

    @property
    def test_path(self) -> str:
        return f"tests/test_{self.module}_connector.py"

    @property
    def contract_case_path(self) -> str:
        return f"{CONTRACT_CASES_DIR}/{self.module}.py"


def derive(name: str) -> Names:
    """Derive module/class/env names per the rules in the module docstring."""
    pascal = "".join(segment.capitalize() for segment in name.split("-"))
    env = "BALT_" + name.upper().replace("-", "_") + "_"
    return Names(name=name, module=name.replace("-", "_"), pascal=pascal, env=env)


def sorted_names(names: list[str]) -> list[str]:
    """isort order: CONSTANTS first, then the rest alphabetically (case-insensitive)."""
    return sorted(names, key=lambda name: (0 if name.isupper() else 1, name.lower()))


def validate_name(name: str, parser: argparse.ArgumentParser) -> None:
    """Reject anything but lowercase kebab-case (no adjacent/trailing hyphens)."""
    if not NAME_RE.fullmatch(name):
        parser.error(
            f"invalid connector name {name!r}: expected lowercase kebab-case "
            "matching [a-z][a-z0-9-]* (for example 'appsflyer' or "
            "'app-store-connect')"
        )
    if name.endswith("-") or "--" in name:
        parser.error(
            f"invalid connector name {name!r}: hyphens must separate non-empty "
            "segments (no trailing or adjacent hyphens)"
        )


# --------------------------------------------------------------------------------------
# Generated files
# --------------------------------------------------------------------------------------

SCHEMAS_PY = '''\
"""Fixed stream declarations for the ${pascal} connector.

Schemas are module-level and explicit — never introspected from the source —
with tz="UTC" on every timestamp field, a derived ``event_date`` partition
column, and the default ``overwrite_partition`` write mode keyed on it so
window re-extraction stays idempotent (the AGENTS.md schema-as-code rule).

SCAFFOLD: the schema below is a PLACEHOLDER. Replace the fields with the real
source columns before implementing ``extract()``.
"""

import pyarrow as pa

from balt.contracts import StreamSpec

__all__ = ["EVENTS_SCHEMA", "EVENTS_SPEC"]

#: PLACEHOLDER schema: replace with the real source columns of the source API.
EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        pa.field("event_date", pa.date32()),
        pa.field("source_id", pa.string()),
    ]
)

EVENTS_SPEC = StreamSpec(
    name="events",
    schema=EVENTS_SCHEMA,
    write_mode="overwrite_partition",
    partition_by=("event_date",),
)
'''

HTTP_CONNECTOR_PY = '''\
"""${pascal} source connector (SCAFFOLD): window-bounded ${name} streams.

Generated by ``.agents/skills/scaffold-connector/scripts/scaffold_connector.py``.
Configuration is complete and extraction is not: settings resolution, the
injectable ``transport=`` seam, ``streams()``, and unknown-stream lookup are
real; ``extract()`` raises
``NotImplementedError`` until the request construction, parsing, and
projection steps are filled in (see the marked block and ``README.md``).

Configuration loads through ``${pascal}Settings`` (a ``pydantic-settings``
``BaseSettings`` class) whose field descriptions name each ``${env}*``
variable; an explicit constructor argument always wins over the environment,
and a missing value raises an error naming the variable. HTTP uses the
standard library (``urllib``) behind an injectable ``transport=`` seam, so
core stays pyarrow-only and tests never touch the network.
"""

import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.${module}.schemas import EVENTS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
${all_names}
]

_BASE_URL_ENV = "${env}BASE_URL"
_API_TOKEN_ENV = "${env}API_TOKEN"


class ${pascal}Settings(BaseSettings):
    """Environment configuration for the ${pascal} connector.

    Loadable via ``${pascal}Settings()`` directly from the environment; every
    field description names its ``${env}*`` variable so the class surfaces the
    exact variable in IDEs. Explicit ``${pascal}Connector`` constructor
    arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="${env}")

    base_url: str = Field(
        description=(
            "API base URL, e.g. https://api.example.com "
            "(environment variable: ${env}BASE_URL)."
        )
    )
    api_token: str = Field(
        description=(
            "API bearer token used for authentication "
            "(environment variable: ${env}API_TOKEN)."
        )
    )


_ENV_VARS = {
    "base_url": _BASE_URL_ENV,
    "api_token": _API_TOKEN_ENV,
}


@dataclass(frozen=True, slots=True)
class TransportResponse:
    """One HTTP response surfaced by a transport: status, body text, and headers."""

    status: int
    body: str
    headers: Mapping[str, str] = field(default_factory=dict)


#: One synchronous HTTP call: ``(url, headers) -> response``.
Transport = Callable[[str, Mapping[str, str]], TransportResponse]

_BY_NAME: dict[str, StreamSpec] = {EVENTS_SPEC.name: EVENTS_SPEC}


class ${pascal}Connector:
    """Extract window-bounded streams from ${name}.

    SCAFFOLD: one fixed stream (``events``) is declared up front from
    ``EVENTS_SPEC``. Configuration comes from ``base_url``/``api_token``
    falling back to the ``${env}*`` environment variables; ``transport``
    swaps the stdlib HTTP call for a test double.
    """

    name = "${module}"

    def __init__(
        self,
        base_url: str | None = None,
        api_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._base_url = base_url
        self._api_token = api_token
        self._transport: Transport = transport if transport is not None else _stdlib_transport

    def streams(self) -> tuple[StreamSpec, ...]:
        return (EVENTS_SPEC,)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        spec = self._resolve(stream)
        self._config()
        # --- SCAFFOLD: fill in from `window` only (never wall clock) -----------------
        # 1. base_url, api_token = self._config(); build headers and the request URL
        #    from window.start/window.end (half-open [start, end), bounds derived
        #    purely from the window).
        # 2. body = self._request(url, headers) — the transport seam above.
        # 3. Parse the payload, project onto spec.schema, re-check every row against
        #    [window.start, window.end), and raise with zero batches emitted when a
        #    declared column is missing from the source (never NULL-filled).
        # 4. Emit pa.RecordBatch.from_pylist(rows, schema=spec.schema).
        raise NotImplementedError(
            f"{type(self).__name__}: extract() for stream {stream!r} is a scaffold from "
            f".agents/skills/scaffold-connector/scripts/scaffold_connector.py — "
            f"implement request construction, parsing, and "
            f"projection onto {spec.schema.names} (see README.md)"
        )

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("base_url", self._base_url),
                ("api_token", self._api_token),
            )
            if value is not None
        }
        try:
            settings = ${pascal}Settings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url, settings.api_token

    def _request(self, url: str, headers: Mapping[str, str]) -> str:
        """Fetch ``url`` through the transport seam; return a 2xx response's body."""
        try:
            response = self._transport(url, dict(headers))
        except urllib.error.URLError as exc:
            raise ConnectionError(f"${pascal} request to {url} failed: {exc}") from exc
        if not 200 <= response.status < 300:
            snippet = " ".join(response.body.split())[:200]
            raise RuntimeError(
                f"${pascal} request failed: HTTP {response.status} from {url}; {snippet}"
            )
        return response.body


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``${env}*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid ${pascal} configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass base_url=/api_token= to the constructor or "
    return ValueError(f"no ${pascal} configuration: {override}set {', '.join(variables)}")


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
'''

SDK_CONNECTOR_PY = '''\
"""${pascal} source connector (SCAFFOLD): window-bounded ${name} streams.

Requires the optional ``${extra}`` extra (``pip install "balt-etl[${extra}]"``);
the vendor SDK is imported lazily inside ``_sdk()`` so the rest of balt never
loads it — permitted locus and rules in
``docs/adr/0003-cloud-sdks-in-connectors.md``.

Generated by ``.agents/skills/scaffold-connector/scripts/scaffold_connector.py``:
settings resolution
(``${env}*`` variables, constructor-overrides-environment, missing-value
errors naming the variable), the injectable ``connect=`` seam, ``streams()``,
and unknown-stream lookup are real; ``extract()`` raises ``NotImplementedError``
until the query, parsing, and projection steps are filled in.
"""

import importlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
${all_names}
]

_ACCOUNT_ID_ENV = "${env}ACCOUNT_ID"
_BATCH_ROWS = 10_000


def _sdk() -> Any:
    """Import the vendor SDK lazily; a missing extra names ``balt-etl[${extra}]``."""
    try:
        # SCAFFOLD: replace "vendor_sdk" with the SDK's real import name.
        sdk = importlib.import_module("vendor_sdk")
    except ImportError as exc:
        raise ImportError(
            "the ${module} connector requires its vendor SDK; install it with "
            'pip install "balt-etl[${extra}]"'
        ) from exc
    return sdk


class ${pascal}Settings(BaseSettings):
    """Environment configuration for the ${pascal} connector.

    Loadable via ``${pascal}Settings()`` directly from the environment; every
    field description names its ``${env}*`` variable so the class surfaces the
    exact variable in IDEs. Explicit ``${pascal}Connector`` constructor
    arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="${env}")

    account_id: str = Field(
        description=(
            "Source account/tenant/project identifier used to connect "
            "(environment variable: ${env}ACCOUNT_ID)."
        )
    )


_ENV_VARS = {
    "account_id": _ACCOUNT_ID_ENV,
}


@dataclass(frozen=True, slots=True)
class ${pascal}Stream:
    """Binds a declared stream schema to a source table and window column.

    SCAFFOLD: adjust the binding fields to the SDK's table/path model (the
    shape here mirrors the bigquery connector).
    """

    spec: StreamSpec
    table: str
    time_column: str


#: Builds the SDK connection from resolved settings; tests inject a fake.
Connect = Callable[[${pascal}Settings], Any]


class ${pascal}Connector:
    """Extract window-bounded streams from ${name}.

    SCAFFOLD: stream bindings come from the constructor (``streams=`` of
    ``${pascal}Stream`` entries, never introspected from the source);
    configuration comes from ``account_id`` falling back to
    ``${env}ACCOUNT_ID``; ``connect`` swaps the SDK client for a test double.
    """

    name = "${module}"

    def __init__(
        self,
        account_id: str | None = None,
        *,
        streams: tuple[${pascal}Stream, ...],
        connect: Connect | None = None,
    ) -> None:
        self._account_id = account_id
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}
        self._connect = connect

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        spec = self._resolve(stream).spec
        self._config()
        # --- SCAFFOLD: fill in from `window` only (never wall clock) -----------------
        # 1. sdk = _sdk(); settings resolves ``${env}*`` above; client =
        #    self._connect(settings) when the seam is injected, else connect through
        #    the SDK (a missing extra already names ``balt-etl[${extra}]``).
        # 2. Compose a parameterized half-open window query over
        #    [window.start, window.end) with tz-aware UTC bindings and a
        #    deterministic ORDER BY; select exactly spec.schema.names (never *).
        # 3. Project onto spec.schema; a declared column missing from the source
        #    raises with zero batches emitted (never NULL-filled); unknown source
        #    columns are never read.
        # 4. Emit pa.RecordBatch.from_pylist(rows, schema=spec.schema) in
        #    _BATCH_ROWS chunks.
        raise NotImplementedError(
            f"{type(self).__name__}: extract() for stream {stream!r} is a scaffold from "
            f".agents/skills/scaffold-connector/scripts/scaffold_connector.py — "
            f"implement the SDK query, parsing, and "
            f"projection onto {spec.schema.names} (see README.md)"
        )

    def _resolve(self, stream: str) -> ${pascal}Stream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> ${pascal}Settings:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = (
            {"account_id": self._account_id} if self._account_id is not None else {}
        )
        try:
            return ${pascal}Settings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``${env}*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid ${pascal} configuration: {exc}")
    override = f"pass {missing[0]}=... to the constructor or "
    return ValueError(f"no ${pascal} configuration: {override}set {', '.join(variables)}")
'''


def init_py(names: Names, kind: str) -> str:
    if kind == "http":
        connector_names = [
            names.connector_cls,
            f"{names.pascal}Settings",
            "Transport",
            "TransportResponse",
        ]
    else:
        connector_names = [
            "Connect",
            names.connector_cls,
            f"{names.pascal}Settings",
            f"{names.pascal}Stream",
        ]
    imported = sorted_names(["EVENTS_SCHEMA", "EVENTS_SPEC", *connector_names])
    exported = "\n".join(f'    "{name}",' for name in imported)
    return Template(
        '''\
"""${pascal} source connector: public imports for the ``${module}`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small.
"""

from balt.connectors.${module}.connector import (
${connector_imports}
)
from balt.connectors.${module}.schemas import (
    EVENTS_SCHEMA,
    EVENTS_SPEC,
)

__all__ = [
${exports}
]
'''
    ).substitute(
        pascal=names.pascal,
        module=names.module,
        connector_imports="\n".join(
            f"    {name}," for name in sorted_names(connector_names)
        ),
        exports=exported,
    )


README_MD = '''\
# ${pascal} connector

SCAFFOLD generated by
`.agents/skills/scaffold-connector/scripts/scaffold_connector.py`.
Extraction is not implemented yet (`extract()` raises `NotImplementedError`).
Every section
below is shaped to the house README pattern (see
`src/balt/connectors/gong/`); replace each SCAFFOLD marker with real
content.

One paragraph describing what this connector extracts and why (SCAFFOLD).

## Endpoint and window mapping

SCAFFOLD: document the endpoint(s) this connector reads and exactly how
`ExtractWindow` maps to request parameters. Bounds must derive from
`window.start`/`window.end` only (never the wall clock) and stay half-open
`[start, end)`; state the client-side re-check that enforces them.

## API reference

SCAFFOLD: link the vendor API reference for every endpoint used (for
example the connector's base documentation index).

## Authentication and configuration

${auth_note}

## Environment variables

Environment loading goes through `${pascal}Settings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`${pascal}Settings()` reads them directly. An explicit constructor argument
always wins over the environment, and a missing value raises an error
naming the variable.

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
${env_rows}

## Streams

### `events`

SCAFFOLD: the placeholder schema from `schemas.py` — replace with the real
source columns (`tz="UTC"` on every timestamp field, and keep the derived
`event_date` partition column or update `partition_by` to match).

| Column | Type | Source field |
| ------ | ---- | ------------ |
| `event_ts` | `timestamp[us, tz=UTC]` | window column (SCAFFOLD) |
| `event_date` | `date32` | derived: UTC date of `event_ts` |
| `source_id` | `string` | SCAFFOLD |

Load shape: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and window re-extraction
overwrites exactly the touched partitions.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.${module} import ${pascal}Connector

connector = ${pascal}Connector(${ctor_example})
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, ${impl_note},
  window → query, parsing, projection)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_${module}_connector.py`.
'''

CHANGELOG_MD = '''\
# Changelog — ${pascal} connector

Notable changes to `balt.connectors.${module}`, newest first.

## [Unreleased]

### Added

- Initial scaffold from
  `.agents/skills/scaffold-connector/scripts/scaffold_connector.py`: `${pascal}Connector`
  (settings resolution over `${env}*` with constructor overrides and
  missing-value errors naming the variables, ${seam_note}, `streams()`,
  unknown-stream lookup), the placeholder `events` `StreamSpec`
  (`overwrite_partition` keyed on `event_date`), the standard package layout
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, and this
  `CHANGELOG.md`), and the five-case test skeleton in
  `tests/test_${module}_connector.py`. SCAFFOLD: extraction logic is not
  implemented yet — `extract()` raises `NotImplementedError`.
'''


def readme_md(names: Names, kind: str) -> str:
    if kind == "http":
        auth_note = (
            "HTTP uses the standard library (`urllib`) behind an injectable\n"
            "`transport=` seam — no extra dependency, and tests substitute a\n"
            "fake transport instead of the network."
        )
        env_rows = (
            f"| `{names.env}BASE_URL` | API base URL | "
            "Yes, unless `base_url=` is passed | `base_url` |\n"
            f"| `{names.env}API_TOKEN` | API bearer token used for authentication | "
            "Yes, unless `api_token=` is passed | `api_token` |"
        )
        ctor_example = "# or base_url=..., api_token=..."
        impl_note = "transport seam"
    else:
        auth_note = (
            f'Install the extra first (`pip install "balt-etl[{names.extra}]"`); the\n'
            "vendor SDK is imported lazily inside `extract()` so balt never loads\n"
            "it unless this connector runs. Tests inject a fake `connect=` seam\n"
            "instead of a real client."
        )
        env_rows = (
            f"| `{names.env}ACCOUNT_ID` | Source account/tenant/project identifier | "
            "Yes, unless `account_id=` is passed | `account_id` |"
        )
        ctor_example = "# or account_id=..., streams=(...), connect=..."
        impl_note = "injectable `connect=` seam"
    return Template(README_MD).substitute(
        pascal=names.pascal,
        module=names.module,
        auth_note=auth_note,
        env_rows=env_rows,
        ctor_example=ctor_example,
        impl_note=impl_note,
    )


def changelog_md(names: Names, kind: str) -> str:
    if kind == "http":
        seam = "stdlib `urllib` transport behind a `transport=` seam"
    else:
        seam = f"lazy SDK import naming `balt-etl[{names.extra}]` and a `connect=` seam"
    return Template(CHANGELOG_MD).substitute(
        pascal=names.pascal, module=names.module, env=names.env, seam_note=seam
    )


HTTP_TEST_PY = '''\
"""Unit tests for the ${pascal} connector: AGENTS.md's five mandated cases.

SCAFFOLD generated by `.agents/skills/scaffold-connector/scripts/scaffold_connector.py`.
The configuration and stream-lookup tests below pass immediately; the five
mandated cases (populated
window, empty window, idempotent rerun, error handling, schema drift) are
shaped to the house test pattern and FAIL with `NotImplementedError` until
`connector.py`'s `extract()` is implemented. HTTP is reached only through the
injectable transport seam, so every response is a sanitized inline fixture
and no network is involved.
"""

import json
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.${module} import (
${import_names}
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

BASE_URL = "https://example.com"
API_TOKEN = "sanitized-api-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

PAYLOAD: list[dict[str, Any]] = [
    # SCAFFOLD: one sanitized source record as the API returns it.
    {
        "event_ts": "2026-01-01T10:30:00+00:00",
        "source_id": "record-0001",
    },
]

#: The same record projected onto EVENTS_SCHEMA — what extract() must emit
#: (``event_date`` is derived from ``event_ts``).
ROWS: list[dict[str, Any]] = [
    {
        "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "event_date": date(2026, 1, 1),
        "source_id": "record-0001",
    },
]


class _FakeTransport:
    """Records every call; replays canned responses (or an empty page by default)."""

    def __init__(
        self,
        responses: list[TransportResponse] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self._responses = list(responses) if responses is not None else None
        self._error = error

    def __call__(self, url: str, headers: Mapping[str, str]) -> TransportResponse:
        self.calls.append((url, dict(headers)))
        if self._error is not None:
            raise self._error
        if self._responses is None:
            return TransportResponse(status=200, body="[]")
        if self._responses:
            return self._responses.pop(0)
        raise AssertionError(f"unexpected transport call: {url}")


def _connector(transport: _FakeTransport | None = None) -> ${pascal}Connector:
    return ${pascal}Connector(
        BASE_URL,
        API_TOKEN,
        transport=transport if transport is not None else _FakeTransport(),
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("${env}BASE_URL", "${env}API_TOKEN"):
        monkeypatch.delenv(name, raising=False)


# --- configuration and streams (pass before extract() is implemented) -------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("${env}BASE_URL", "https://env.example.com")
    monkeypatch.setenv("${env}API_TOKEN", "env-api-token")
    settings = ${pascal}Settings()  # no connector arguments involved
    assert settings.base_url == "https://env.example.com"
    assert settings.api_token == "env-api-token"
    for field_name, variable in (
        ("base_url", "${env}BASE_URL"),
        ("api_token", "${env}API_TOKEN"),
    ):
        description = ${pascal}Settings.model_fields[field_name].description or ""
        assert variable in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("${env}BASE_URL", "https://env.example.com")
    monkeypatch.setenv("${env}API_TOKEN", "env-api-token")
    settings = ${pascal}Settings()
    assert settings.base_url == "https://env.example.com"
    assert settings.api_token == "env-api-token"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("${env}BASE_URL", "https://env.example.com")
    monkeypatch.setenv("${env}API_TOKEN", "env-api-token")
    settings = ${pascal}Settings(
        base_url="https://ctor.example.com",
        api_token="ctor-token",
    )
    assert settings.base_url == "https://ctor.example.com"
    assert settings.api_token == "ctor-token"


@pytest.mark.parametrize(
    ("config", "missing"),
    [
        ({"api_token": API_TOKEN}, "${env}BASE_URL"),
        ({"base_url": BASE_URL}, "${env}API_TOKEN"),
    ],
)
def test_missing_config_names_environment_variable(
    config: dict[str, str], missing: str
) -> None:
    connector = ${pascal}Connector(**config, transport=_FakeTransport())
    with pytest.raises(ValueError, match=missing):
        connector.extract("events", WINDOW)


def test_streams_declares_events_spec() -> None:
    assert _connector().streams() == (EVENTS_SPEC,)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----
# SCAFFOLD: these fail with NotImplementedError until extract() is implemented;
# keep the shapes and tighten the matches to the real error messages.


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    payload = json.dumps(PAYLOAD)  # SCAFFOLD: replace with a real fixture payload
    transport = _FakeTransport([TransportResponse(status=200, body=payload)])
    counts = assert_connector_contract(_connector(transport), WINDOW)
    assert counts == {"events": len(ROWS)}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # default fake transport answers an empty page
    assert list(connector.extract("events", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    payload = json.dumps(PAYLOAD)
    transport = _FakeTransport(
        [
            TransportResponse(status=200, body=payload),
            TransportResponse(status=200, body=payload),
        ]
    )
    connector = _connector(transport)
    first = _rows_of(connector.extract("events", WINDOW))
    second = _rows_of(connector.extract("events", WINDOW))
    assert first == second
    assert first == ROWS


@pytest.mark.parametrize(
    ("body", "needle"),
    [
        ("<html>not json</html>", "JSON"),
        (json.dumps({"error": "bad request"}), "bad request"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(body: str, needle: str) -> None:
    """Case 4 — error handling: a failed payload emits zero batches.

    SCAFFOLD: extend with HTTP 4xx/5xx (status + endpoint + body snippet),
    401 naming the rejected token, and transport URLError -> ConnectionError.
    """
    transport = _FakeTransport([TransportResponse(status=200, body=body)])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match=needle):  # SCAFFOLD: adjust to real errors
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    """Case 5 — a declared column missing from the source raises, never NULL-fills.

    SCAFFOLD: also cover the other direction — a source column added after the
    spec was declared leaves the stream unchanged (undeclared fields dropped).
    """
    incomplete = [
        {key: value for key, value in row.items() if key != "source_id"} for row in PAYLOAD
    ]
    transport = _FakeTransport([TransportResponse(status=200, body=json.dumps(incomplete))])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="source_id"):  # SCAFFOLD: real message
        emitted.extend(_connector(transport).extract("events", WINDOW))
    assert emitted == []
'''

SDK_TEST_PY = '''\
"""Unit tests for the ${pascal} connector: AGENTS.md's five mandated cases.

SCAFFOLD generated by `.agents/skills/scaffold-connector/scripts/scaffold_connector.py`.
The configuration and stream-lookup tests below pass immediately; the five
mandated cases (populated
window, empty window, idempotent rerun, error handling, schema drift) are
shaped to the house test pattern and FAIL with `NotImplementedError` until
`connector.py`'s `extract()` is implemented. The SDK is reached only through
the injectable `connect=` seam, so no real client or network is involved.
"""

from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.${module} import (
${import_names}
)
from balt.contracts import ExtractWindow
from balt.testing import assert_connector_contract

ACCOUNT_ID = "sanitized-account-id"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

ROWS: list[dict[str, Any]] = [
    # SCAFFOLD: one sanitized spec-exact row per source record.
    {
        "event_ts": datetime(2026, 1, 1, 10, 30, tzinfo=UTC),
        "event_date": date(2026, 1, 1),
        "source_id": "record-0001",
    },
]

_STREAMS: tuple[${pascal}Stream, ...] = (
    # SCAFFOLD: adjust table/time_column to the source's naming.
    ${pascal}Stream(
        spec=EVENTS_SPEC,
        table="schema.table",
        time_column="event_ts",
    ),
)


def _fake_connect(settings: ${pascal}Settings) -> Any:
    """SCAFFOLD: fake SDK connection — shape it to the real client/cursor API.

    Once extract() is implemented, return a fake client that yields ROWS for
    WINDOW (see the generated tests/contract_cases/${module}.py).
    """
    raise NotImplementedError(
        "scaffold fake connect seam: return a fake ${pascal} client yielding ROWS"
    )


def _connector(connect: Connect | None = None) -> ${pascal}Connector:
    return ${pascal}Connector(
        ACCOUNT_ID,
        streams=_STREAMS,
        connect=connect if connect is not None else _fake_connect,
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("${env}ACCOUNT_ID", raising=False)


# --- configuration and streams (pass before extract() is implemented) -------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("${env}ACCOUNT_ID", "env-account-id")
    settings = ${pascal}Settings()  # no connector arguments involved
    assert settings.account_id == "env-account-id"
    description = ${pascal}Settings.model_fields["account_id"].description or ""
    assert "${env}ACCOUNT_ID" in description


def test_env_config_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("${env}ACCOUNT_ID", "env-account-id")
    settings = ${pascal}Settings()
    assert settings.account_id == "env-account-id"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("${env}ACCOUNT_ID", "env-account-id")
    settings = ${pascal}Settings(account_id="ctor-account-id")
    assert settings.account_id == "ctor-account-id"


def test_missing_config_names_environment_variable() -> None:
    connector = ${pascal}Connector(streams=_STREAMS)
    with pytest.raises(ValueError, match="${env}ACCOUNT_ID"):
        connector.extract("events", WINDOW)


def test_streams_declares_events_spec() -> None:
    assert _connector().streams() == (EVENTS_SPEC,)


def test_unknown_stream_lists_configured_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -----
# SCAFFOLD: these fail with NotImplementedError until extract() is implemented;
# keep the shapes and tighten the matches to the real error messages.


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": len(ROWS)}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    connector = _connector()  # SCAFFOLD: the fake connect must yield no rows
    assert list(connector.extract("events", WINDOW)) == []
    counts = assert_connector_contract(connector, WINDOW)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector()
    first = _rows_of(connector.extract("events", WINDOW))
    second = _rows_of(connector.extract("events", WINDOW))
    assert first == second
    assert first == ROWS


def test_4_error_handling_raises_with_zero_batches() -> None:
    """Case 4 — an SDK failure raises and emits zero batches.

    SCAFFOLD: shape the fake failure to the real SDK's exceptions once
    extract() translates them (preserving the cause, naming the stream).
    """

    def broken_connect(settings: ${pascal}Settings) -> Any:
        del settings
        raise ConnectionError("connection refused (scaffold fake SDK failure)")

    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="connection refused"):
        emitted.extend(_connector(broken_connect).extract("events", WINDOW))
    assert emitted == []


def test_5_schema_drift_missing_declared_column_raises_zero_batches() -> None:
    """Case 5 — a declared column missing from the source raises, never NULL-fills.

    SCAFFOLD: also cover the other direction — a source column added after the
    spec was declared leaves the stream unchanged (undeclared fields dropped).
    """
    incomplete = [
        {key: value for key, value in row.items() if key != "source_id"} for row in ROWS
    ]

    def connect(settings: ${pascal}Settings) -> Any:
        del settings
        return incomplete  # SCAFFOLD: shape to the real client's row source

    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="source_id"):  # SCAFFOLD: real message
        emitted.extend(_connector(connect).extract("events", WINDOW))
    assert emitted == []
'''


# --------------------------------------------------------------------------------------
# Contract-gate registration module (tests/contract_cases/<module>.py)
# --------------------------------------------------------------------------------------

CONTRACT_CASE_HTTP = '''\
"""Contract case for ${pascal}Connector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "${pascal}Connector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ${pascal}Connector: env configuration and a fake transport."""
    from collections.abc import Mapping

    from balt.connectors.${module} import (
${import_names}
    )

    monkeypatch.setenv("${env}BASE_URL", "https://gate.example.com")
    monkeypatch.setenv("${env}API_TOKEN", "gate-api-token")

    def transport(url: str, headers: Mapping[str, str]) -> TransportResponse:
        # SCAFFOLD: return one 200 body yielding spec-exact rows for the canonical
        # window 2026-01-01T00:00Z -> 2026-01-01T01:00Z (see
        # tests/contract_cases/gong.py for the house shape).
        return TransportResponse(status=200, body="[]")

    return ${pascal}Connector(transport=transport)
'''

CONTRACT_CASE_SDK = '''\
"""Contract case for ${pascal}Connector."""

import pytest

from balt.contracts import Connector

CONNECTOR_NAME = "${pascal}Connector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured ${pascal}Connector: env configuration and a fake connect seam."""
    from balt.connectors.${module} import (
${import_names}
    )

    monkeypatch.setenv("${env}ACCOUNT_ID", "gate-account-id")

    def connect(settings: ${pascal}Settings) -> object:
        # SCAFFOLD: return a fake SDK client yielding spec-exact rows for the
        # canonical window 2026-01-01T00:00Z -> 2026-01-01T01:00Z (see
        # tests/contract_cases/snowflake.py for the house shape).
        raise NotImplementedError("scaffold fake connect seam")

    return ${pascal}Connector(
        streams=(
            ${pascal}Stream(
                spec=EVENTS_SPEC,
                table="schema.table",
                time_column="event_ts",
            ),
        ),
        connect=connect,
    )
'''


def contract_case_py(names: Names, kind: str) -> str:
    """Render the contract-case module the gate auto-discovers for this connector."""
    if kind == "http":
        import_list = [f"{names.pascal}Connector", "TransportResponse"]
        template = CONTRACT_CASE_HTTP
    else:
        import_list = [
            "EVENTS_SPEC",
            f"{names.pascal}Connector",
            f"{names.pascal}Settings",
            f"{names.pascal}Stream",
        ]
        template = CONTRACT_CASE_SDK
    import_names = "\n".join(f"        {name}," for name in sorted_names(import_list))
    return Template(template).substitute(
        pascal=names.pascal,
        module=names.module,
        env=names.env,
        import_names=import_names,
    )


def pyproject_snippet(names: Names, target: Path) -> str:
    """Paste-ready ``[project.optional-dependencies]`` lines for ``--kind sdk``."""
    extra = names.extra
    requirement = "<sdk-requirement>"
    note = f'# SCAFFOLD: e.g. "vendor-sdk>=1.0" (same requirement as the {extra} extra)'
    path = target / PYPROJECT_FILE
    lines = [f"--- paste into {PYPROJECT_FILE} [project.optional-dependencies] ---"]
    if not path.is_file():
        lines += [
            f"# {PYPROJECT_FILE} not found under {target} — generic placeholders:",
            f'{extra} = ["{requirement}"]  {note}',
            f'all = ["balt-etl[...,{extra}]"]  # append {extra} to the existing list',
            "dev = [",
            f'    "{requirement}",  {note}',
            "]",
        ]
        return "\n".join(lines) + "\n"
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
        deps = dict(data["project"]["optional-dependencies"])
    except (tomllib.TOMLDecodeError, KeyError, OSError) as exc:
        lines.append(f"# could not read {PYPROJECT_FILE} ({exc}) — generic placeholders:")
        lines += [
            f'{extra} = ["{requirement}"]  {note}',
            f'all = ["balt-etl[...,{extra}]"]',
            f'    "{requirement}",  # inside dev = [...]',
        ]
        return "\n".join(lines) + "\n"
    lines.append(f'{extra} = ["{requirement}"]  {note}')
    if extra in deps:
        lines.append(f"# {extra} already declared in {PYPROJECT_FILE}")
    else:
        inner: list[str] = []
        for entry in deps.get("all", []):
            if isinstance(entry, str) and entry.startswith("balt-etl[") and entry.endswith("]"):
                inner.extend(part for part in entry[len("balt-etl[") : -1].split(",") if part)
        if inner:
            joined = ",".join([*inner, extra])
            lines.append(f'all = ["balt-etl[{joined}]"]')
        else:
            lines.append(f'# add {extra} to the existing all = ["balt-etl[...]"] entry')
    lines.append("dev = [")
    for entry in deps.get("dev", []):
        lines.append(f'    "{entry}",')
    lines.append(f'    "{requirement}",  {note}')
    lines.append("]")
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------------------

DESCRIPTION = """\
Scaffold a new balt connector package (AGENTS.md house pattern) under
src/balt/connectors/<module>/ plus its five-case test skeleton in
tests/test_<module>_connector.py and its contract-gate registration module
tests/contract_cases/<module>.py (declaring CONNECTOR_NAME + factory — drop
it in; no shared file is edited). For --kind sdk it also prints the
pyproject.toml extra lines, the one shared-file snippet (pyproject stays
coordinator-owned). Refuses to overwrite existing output.
"""

EPILOG = """\
examples:
  python .agents/skills/scaffold-connector/scripts/scaffold_connector.py appsflyer
  python .agents/skills/scaffold-connector/scripts/scaffold_connector.py snowflake --kind sdk
  python .agents/skills/scaffold-connector/scripts/scaffold_connector.py my-source

name derivation (kebab-case input drives every generated name):
  input name    app-store-connect          onesignal
  module        app_store_connect          onesignal
  class         AppStoreConnectConnector   OnesignalConnector
  env prefix    BALT_APP_STORE_CONNECT_*   BALT_ONESIGNAL_*
  test module   tests/test_app_store_connect_connector.py
  contract case tests/contract_cases/app_store_connect.py

rules: the name must match [a-z][a-z0-9-]* with no adjacent or trailing
hyphens; the module is the name with '-' replaced by '_'; the class is each
hyphen-separated segment capitalized with 'Connector' appended; the env prefix
is 'BALT_' + the name upper-cased ('-' -> '_') + '_'.

registration: the generated tests/contract_cases/<module>.py declares
CONNECTOR_NAME and factory — exactly what the contract gate auto-discovers —
so registering the connector needs no shared-file edit at all.

import safety: generated modules never raise at import time (the contract
gate imports every module under src/balt and every contract case under
tests/contract_cases/). An unfilled scaffold fails the gate loudly instead —
extract() raises NotImplementedError, so every failure stays scoped to this
one connector instead of breaking the test session.
"""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scaffold_connector.py",
        description=DESCRIPTION,
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "name",
        help="connector name in lowercase kebab-case (e.g. appsflyer, app-store-connect)",
    )
    parser.add_argument(
        "--kind",
        choices=("http", "sdk"),
        default="http",
        help="http: stdlib urllib + transport= seam (default); sdk: lazy vendor SDK "
        "import + connect= seam and a pyproject extra",
    )
    parser.add_argument(
        "--target",
        type=Path,
        default=Path.cwd(),
        help="repository root to scaffold into (default: the current directory)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    validate_name(args.name, parser)
    names = derive(args.name)
    target: Path = args.target
    if target.exists() and not target.is_dir():
        print(f"scaffold: --target {target} exists and is not a directory", file=sys.stderr)
        return 1

    package_dir = target / "src" / "balt" / "connectors" / names.module
    test_file = target / names.test_path
    if args.kind == "http":
        test_imports = [
            "EVENTS_SPEC",
            names.connector_cls,
            f"{names.pascal}Settings",
            "TransportResponse",
        ]
        all_list = [
            "Transport",
            "TransportResponse",
            names.connector_cls,
            f"{names.pascal}Settings",
        ]
        connector_template, test_template = HTTP_CONNECTOR_PY, HTTP_TEST_PY
    else:
        test_imports = [
            "EVENTS_SPEC",
            "Connect",
            names.connector_cls,
            f"{names.pascal}Settings",
            f"{names.pascal}Stream",
        ]
        all_list = [
            "Connect",
            names.connector_cls,
            f"{names.pascal}Settings",
            f"{names.pascal}Stream",
        ]
        connector_template, test_template = SDK_CONNECTOR_PY, SDK_TEST_PY
    import_names = "\n".join(f"    {name}," for name in sorted_names(test_imports))
    all_names = "\n".join(f'    "{name}",' for name in sorted_names(all_list))
    outputs: list[tuple[Path, str]] = [
        (package_dir / "__init__.py", init_py(names, args.kind)),
        (package_dir / "schemas.py", Template(SCHEMAS_PY).substitute(names.__dict__)),
        (
            package_dir / "connector.py",
            Template(connector_template).substitute(
                names.__dict__, extra=names.extra, all_names=all_names
            ),
        ),
        (package_dir / "README.md", readme_md(names, args.kind)),
        (package_dir / "CHANGELOG.md", changelog_md(names, args.kind)),
        (
            test_file,
            Template(test_template).substitute(names.__dict__, import_names=import_names),
        ),
        (target / names.contract_case_path, contract_case_py(names, args.kind)),
    ]

    # Refuse anything that exists: never overwrite a package, test, case, or partial run.
    existing = [path for path, _ in outputs if path.exists()]
    if existing:
        for path in existing:
            print(f"scaffold: refusing to overwrite existing {path}", file=sys.stderr)
        return 1

    for path, content in outputs:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    rule = "=" * 74
    print(rule)
    print(f"Generated {names.connector_cls} ({args.kind} kind) under {target}:")
    for path, _ in outputs:
        print(f"  {path}")
    print(rule)
    print(
        "Registration done: the generated "
        f"{names.contract_case_path} declares CONNECTOR_NAME + factory, which is\n"
        "exactly what the contract gate auto-discovers — no shared-file edit."
    )
    if args.kind == "sdk":
        print(rule)
        print(pyproject_snippet(names, target), end="")
    print(rule)
    print(
        "Next: fill in schemas.py and connector.py, the canonical-window fixture in "
        f"{names.contract_case_path},\nand the five cases in {names.test_path}."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
